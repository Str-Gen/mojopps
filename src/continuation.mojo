"""Resume a bidirectional reducer across independently grouped input tiles."""

from std.atomic import Atomic
from std.sys import size_of
from max.gpu import global_idx
from group import Bytes, MutableBytes, Input, Output
from capture import Tick
from session import Metrics, Policy
from features import Detailed
from packet import Packet
from history import Interval, MAX_INTERVALS
from reduce import Cursor

# Tenants keep a compact history until either direction needs more room.
# The large arena holds the same 1024 intervals per direction as History.
comptime SHORT = 8
comptime LONG = MAX_INTERVALS
comptime KEYS = 0
comptime ERROR = 1
comptime LARGE = 2
comptime WORDS = 3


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
    M: Metrics, stride: Int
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
    var i = global_idx.x
    # A rejected tile can have uninitialized states. Do not visit any.
    if control.unsafe_offset(ERROR)[] or i >= Int(control[]):
        return
    # SAFETY: every state below control[KEYS] was initialized by
    # continue_runs or the oversized-key binder before this launch.
    # This sweep also visits keys that were absent from the entire tile.
    ref saved = states.unsafe_bitcast[Saved[M]]().unsafe_offset(i)[]
    saved.cursor.finish(
        Policy(active, idle, early),
        scans.unsafe_bitcast[Tick](),
        Int(scan_count),
        last,
        final != 0,
        results,
        rows,
        capacity,
    )
