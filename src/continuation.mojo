"""Resume a bidirectional reducer across independently grouped input tiles."""

from std.atomic import Atomic
from std.sys import size_of
from std.sys.info import align_of
from max.gpu import global_idx, thread_idx, WARP_SIZE
from max.gpu.primitives import warp
from group import Bytes, MutableBytes, Input, Output
from capture import Tick
from session import Flow, Metrics, Policy
from features import Detailed
from packet import Packet
from history import Interval, MAX_INTERVALS
from reduce import Cursor, Result, save

# Tenants keep a compact history until either direction needs more room.
# The large arena holds the same 1024 intervals per direction as History.
comptime SHORT = 8
comptime LONG = MAX_INTERVALS
comptime KEYS = 0
comptime ERROR = 1
comptime LARGE = 2
comptime WORDS = 3
# Keep sixteen final results in flight per warp on 32- and 64-lane targets.
comptime CLOSE_LANES = max(1, WARP_SIZE // 16)


@fieldwise_init
struct Saved[M: Metrics](Copyable):
    var cursor: Cursor[Self.M]
    var page: Int


def _lookup(
    packet: Packet,
    slots: Output,
    keys: MutableBytes,
    control: Output,
    known: UInt32,
    limit: UInt32,
    mask: UInt32,
) -> Int:
    """Return a stable zero-based row or reject this transaction.

    The caller invokes this once per *distinct* key in this tile. Only
    representatives allocated before the tile can possibly be a match.
    No thread reads another thread's in-progress initialization.
    """
    var h = packet.fingerprint() & mask
    var probes = 0
    var records = keys.unsafe_bitcast[Packet]()
    while probes < 128:
        # SAFETY: slots has mask+1 entries. Values 1..known refer to the
        # immutable representatives installed in completed earlier launches.
        var cell = slots.unsafe_offset(Int(h))
        var seen: UInt32 = 0
        if Atomic[UInt32].compare_exchange[weak=True](cell, seen, UInt32.max):
            var index = Atomic[UInt32].fetch_add(control, 1)
            if index >= limit:
                return -1
            records.unsafe_offset(Int(index))[] = packet
            Atomic[UInt32].store[ordering=.relaxed](cell, index + 1)
            return Int(index)
        if seen == 0:
            continue
        if seen <= known and packet.matches(
            records.unsafe_offset(Int(seen) - 1)[]
        ):
            return Int(seen) - 1
        h = (h + 1) & mask
        probes += 1
    return -1


def continue_runs[
    M: Metrics, stride: Int
](
    data: Bytes,
    order: Input,
    groups: Input,
    counts: Input,
    starts: Input,
    scans: Bytes,
    slots: Output,
    keys: MutableBytes,
    states: MutableBytes,
    scratch: MutableBytes,
    control: Output,
    results: MutableBytes,
    rows: Output,
    n: UInt32,
    scan_count: UInt32,
    known: UInt32,
    limit: UInt32,
    mask: UInt32,
    pages: UInt32,
    capacity: UInt32,
    active: Int64,
    idle: Int64,
    early: Int64,
):
    comptime assert size_of[Saved[M]]() == stride
    var i = global_idx.x
    if i >= Int(n):
        return
    # SAFETY: Runs provides group segments and original packet indices.
    var slot = Int(groups.unsafe_offset(i)[])
    var ids = order.unsafe_offset(Int(starts.unsafe_offset(slot)[]))
    var packets = data.unsafe_bitcast[Packet]()
    var first = packets.unsafe_offset(Int(ids[]))[]
    var index = _lookup(first, slots, keys, control, known, limit, mask)
    if index < 0:
        Atomic[UInt32].store[ordering=.relaxed](control.unsafe_offset(ERROR), 1)
        return
    var policy = Policy(active, idle, early)
    # SAFETY: the unique group for this key owns its state and history.
    var saved = states.unsafe_bitcast[Saved[M]]().unsafe_offset(index)
    var current = Saved[M](Cursor[M](first, policy), -1)
    if index < Int(known):
        current = saved[].copy()
    var intervals = scratch.unsafe_bitcast[Interval]()
    var extent = 2 * SHORT
    comptime if M == Detailed:
        if current.page < 0:
            intervals = intervals.unsafe_offset(2 * SHORT * index)
        else:
            extent = 2 * LONG
            intervals = intervals.unsafe_offset(
                2 * SHORT * Int(limit) + extent * current.page
            )
    for j in range(Int(counts.unsafe_offset(slot)[])):
        var idx = Int(ids.unsafe_offset(j)[])
        var p = packets.unsafe_offset(idx)[]
        comptime if M == Detailed:
            # One observation adds at most one interval. Promote *before*
            # a side could reach the other side's storage.
            if (
                current.page < 0
                and p.proto() == 6
                and (
                    current.cursor.sizes[0] == SHORT
                    or current.cursor.sizes[1] == SHORT
                )
            ):
                var page = Atomic[UInt32].fetch_add(
                    control.unsafe_offset(LARGE), 1
                )
                if page >= pages:
                    Atomic[UInt32].store[ordering=.relaxed](
                        control.unsafe_offset(ERROR), 2
                    )
                    return
                current.page = Int(page)
                var dst = scratch.unsafe_bitcast[Interval]().unsafe_offset(
                    2 * SHORT * Int(limit) + 2 * LONG * Int(page)
                )
                for k in range(Int(current.cursor.sizes[0])):
                    dst.unsafe_offset(k)[] = intervals.unsafe_offset(k)[]
                for k in range(Int(current.cursor.sizes[1])):
                    dst.unsafe_offset(
                        2 * LONG - 1 - k
                    )[] = intervals.unsafe_offset(2 * SHORT - 1 - k)[]
                intervals = dst
                extent = 2 * LONG
        current.cursor.step(
            p,
            idx,
            policy,
            scans.unsafe_bitcast[Tick](),
            Int(scan_count),
            intervals,
            extent,
            results,
            rows,
            capacity,
        )
    if not scan_count:
        current.cursor.previous = -1
    # Saved holds only plain numeric state, never pointers into this tile.
    saved.unsafe_write(current^)


def close_tile[
    M: Metrics, stride: Int, lanes: Int = 1
](
    states: MutableBytes,
    control: Input,
    scans: Bytes,
    results: MutableBytes,
    rows: Output,
    capacity: UInt32,
    scan_count: UInt32,
    last: Int64,
    final: UInt32,
    active: Int64,
    idle: Int64,
    early: Int64,
):
    comptime assert size_of[Saved[M]]() == stride
    comptime assert WARP_SIZE % lanes == 0
    # Visit every installed key, including those absent from this tile
    # and the oversized keys bound separately. A failed reservation can
    # leave uninitialized states. Do not visit any on rejection.
    var i = global_idx.x // lanes
    var lane = thread_idx.x % lanes
    var row = UInt32.max
    if lane == 0 and not control.unsafe_offset(ERROR)[] and i < Int(control[]):
        ref state = states.unsafe_bitcast[Saved[M]]().unsafe_offset(i)[]
        var cause = state.cursor.finish_cause(
            Policy(active, idle, early),
            scans.unsafe_bitcast[Tick](),
            Int(scan_count),
            last,
            final != 0,
        )
        if cause:
            comptime if lanes == 1:
                save(state.cursor.flow, cause, results, rows, capacity)
            else:
                row = Atomic[UInt32].fetch_add[ordering=.relaxed](rows, 1)
                if row < capacity:
                    results.unsafe_bitcast[Result[M]]().unsafe_offset(
                        Int(row)
                    )[].cause = Int64(cause)
    comptime if lanes > 1:
        # Even lanes beyond the last state take part in the shuffle.
        row = warp.shuffle_idx(row, UInt32((thread_idx.x % WARP_SIZE) - lane))
        if row >= capacity:
            return
        # SAFETY: Layout requires plain numeric copies. The table is zeroed
        # before its first use, including Flow's internal padding. The leader
        # alone writes the cause. Each lane copies disjoint words of Flow.
        var src = Pointer(
            to=states.unsafe_bitcast[Saved[M]]().unsafe_offset(i)[].cursor.flow
        ).unsafe_bitcast[UInt8]()
        var dst = Pointer(
            to=results.unsafe_bitcast[Result[M]]()
            .unsafe_offset(Int(row))[]
            .flow
        ).unsafe_bitcast[UInt8]()
        comptime chunk = min(16, align_of[Flow[M]]())
        comptime n = size_of[Flow[M]]()
        comptime assert n % chunk == 0
        comptime for turn in range((n + lanes * chunk - 1) // (lanes * chunk)):
            var at = (turn * lanes + lane) * chunk
            if at < n:
                dst.unsafe_offset(at).unsafe_store[
                    width=chunk, alignment=chunk
                ](
                    src.unsafe_offset(at).unsafe_load[
                        width=chunk, alignment=chunk
                    ]()
                )
