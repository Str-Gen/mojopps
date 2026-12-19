"""Resume a bidirectional reducer across independently grouped input tiles."""

from std.atomic import Atomic
from std.bit import count_trailing_zeros
from std.sys import size_of
from std.sys.info import align_of
from max.gpu import global_idx, thread_idx, WARP_SIZE
from max.gpu.primitives import warp
from group import Bytes, MutableBytes, Input, Output
from capture import Tick
from session import Flow, Metrics, Policy, Session
from features import Detailed, Direction, measurements
from packet import Packet, FIN, RST
from history import Interval, MAX_INTERVALS
from reduce import Cursor, Result, save

# Tenants keep a compact history until either direction needs more room.
# The large arena holds the same 1024 intervals per direction as History.
comptime SHORT = 8
comptime LONG = MAX_INTERVALS
comptime KEYS = 0
comptime ERROR = 1
comptime LARGE = 2
comptime REJECTED = 3
comptime PARTIAL = 4
comptime WORDS = 5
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
        var seen = Atomic[UInt32].load[ordering=.relaxed](cell)
        if not seen and Atomic[UInt32].compare_exchange[weak=True](
            cell, seen, UInt32.max
        ):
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


# Each regular group has two mapping words. The first holds the state
# index and flags. FRESH discards stale per-direction fields. SERIAL
# schedules ordered processing for a suffix, possibly the whole run.
# The second word counts packets accepted before that suffix.
# An invalid claim publishes only the all-ones sentinel.
comptime SERIAL = UInt32(1 << 31)
comptime FRESH = UInt32(1 << 30)


def side_runs(
    data: Bytes,
    order: Input,
    groups: Input,
    tags: Bytes,
    starts: Input,
    mapping: Input,
    states: MutableBytes,
    n: UInt32,
):
    var i = global_idx.x
    if i >= 2 * Int(n):
        return
    # Adjacent lanes handle the same direction of neighboring keys.
    var side = Int(i >= Int(n))
    i -= side * Int(n)
    var word = mapping.unsafe_offset(i)[]
    if word == UInt32.max:
        return
    var length = Int(mapping.unsafe_offset(Int(n) + i)[])
    if not length:
        return
    var index = word & (FRESH - 1)
    var slot = Int(groups.unsafe_offset(i)[])
    var start = Int(starts.unsafe_offset(slot)[])
    var ids = order.unsafe_offset(start)
    var packets = data.unsafe_bitcast[Packet]()
    var saved = states.unsafe_bitcast[Saved[Detailed]]().unsafe_offset(
        Int(index)
    )
    # SAFETY: the core launch has published this prefix. One lane
    # updates each direction. The ordered launch follows on this stream.
    var dst = saved[].cursor.flow.metrics.dirs.unsafe_ptr().unsafe_offset(side)
    var local = Direction() if word & FRESH else dst[].copy()
    # Each group uses its own segment of the former spill mask. Mask
    # the final partial byte after complementing the direction bits.
    for j in range(0, length, 8):
        var bits = UInt32(tags.unsafe_offset(start + j // 8)[])
        if not side:
            bits = ~bits
        bits &= UInt32.max >> UInt32(32 - min(8, length - j))
        while bits:
            var at = j + Int(count_trailing_zeros(bits))
            var p = packets.unsafe_offset(Int(ids.unsafe_offset(at)[]))[]
            local.update(p, measurements(p))
            bits &= bits - 1
    # The core pass has already written retransmissions and completed
    # bulks on both sides. A freshly opened direction still needs to
    # preserve those values. Copy only fields owned by update().
    dst[].series = local.series.copy()
    dst[].flags = local.flags
    dst[].initial = local.initial
    dst[].nonzero = local.nonzero
    dst[].duplicates = local.duplicates
    dst[].zero_window = local.zero_window
    dst[].candidate = local.candidate


@inline(.always)
def _copy_core(mut dst: Saved[Detailed], src: Saved[Detailed]):
    # Every field updated by track(), Session.observe() and the shared
    # Detailed.add[False]() pass. Timelines and flags local to one
    # direction stay in device memory until side_runs reads them.
    # Adding fields requires assigning them to the owning pass.
    comptime assert reflect[Saved[Detailed]].field_count() == 2
    comptime assert reflect[Cursor[Detailed]].field_count() == 5
    comptime assert reflect[Flow[Detailed]].field_count() == 2
    comptime assert reflect[Detailed].field_count() == 13
    comptime assert reflect[Direction].field_count() == 11
    dst.page = src.page
    dst.cursor.previous = src.cursor.previous
    dst.cursor.sizes = src.cursor.sizes
    dst.cursor.heads = src.cursor.heads
    dst.cursor.opened = src.cursor.opened
    dst.cursor.flow.session = src.cursor.flow.session.copy()
    ref a = dst.cursor.flow.metrics
    ref b = src.cursor.flow.metrics
    a.all = b.all.copy()
    a.active = b.active.copy()
    a.idle = b.idle.copy()
    a.active_start = b.active_start
    a.subflows = b.subflows
    a.icmp = b.icmp.copy()
    a.flags = b.flags
    a.bulk_dir = b.bulk_dir
    a.bulk_start = b.bulk_start
    a.bulk_end = b.bulk_end
    a.bulk_bytes = b.bulk_bytes
    a.bulk_count = b.bulk_count
    comptime for side in range(2):
        a.dirs[side].retrans = b.dirs[side].retrans
        a.dirs[side].packets = b.dirs[side].packets.copy()
        a.dirs[side].size = b.dirs[side].size.copy()
        a.dirs[side].duration = b.dirs[side].duration.copy()


def continue_runs[
    M: Metrics, stride: Int, fast: Bool = False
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
    mapping: Output,
    routed: MutableBytes,
    split: UInt32,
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
    var begin = 0
    var word = UInt32(0)
    if M == Detailed and not fast and split:
        # Only ordered suffixes reach this launch. Never touch a failed
        # reservation or visit an already-consumed packet twice.
        word = mapping.unsafe_offset(i)[]
        if word == UInt32.max or not (word & SERIAL):
            return
        begin = Int(mapping.unsafe_offset(Int(n) + i)[])
    # SAFETY: Runs provides group segments and original packet indices.
    var slot = Int(groups.unsafe_offset(i)[])
    var start = Int(starts.unsafe_offset(slot)[])
    var ids = order.unsafe_offset(start)
    var packets = data.unsafe_bitcast[Packet]()
    var first = packets.unsafe_offset(Int(ids[]))[]
    var index: Int
    if M == Detailed and not fast and split:
        index = Int(word & (FRESH - 1))
    else:
        index = _lookup(first, slots, keys, control, known, limit, mask)
        if index < 0:
            Atomic[UInt32].store[ordering=.relaxed](
                control.unsafe_offset(ERROR), 1
            )
            comptime if fast and M == Detailed:
                mapping.unsafe_offset(i)[] = UInt32.max
            return
    var policy = Policy(active, idle, early)
    # SAFETY: the unique group for this key owns its state and history.
    var saved = states.unsafe_bitcast[Saved[M]]().unsafe_offset(index)
    var current = Saved[M](Cursor[M](first, policy), -1)
    var bits = UInt32(0)
    var clock = Int64(-1)
    var prior_fin = False
    var length = Int(counts.unsafe_offset(slot)[])
    var accepted = length
    comptime if fast and M == Detailed:
        var fresh = index >= Int(known)
        if not fresh:
            current.page = saved[].page
            if saved[].cursor.opened:
                _copy_core(
                    rebind[Saved[Detailed]](current),
                    rebind[Saved[Detailed]](saved[]),
                )
            else:
                fresh = True
        ref session = current.cursor.flow.session
        # The last clock event conservatively covers all skipped records.
        # Move to the ordinary pass at the first uncertain boundary.
        if scan_count:
            clock = (
                scans.unsafe_bitcast[Tick]()
                .unsafe_offset(Int(scan_count) - 1)[]
                .ts
            )
        prior_fin = (
            session.peers[0].fin_end >= 0 or session.peers[1].fin_end >= 0
        )
        word = UInt32(index) | (FRESH if fresh else 0)
    else:
        # The prefix may have initialized a key newer than known.
        if begin or index < Int(known):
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
    for j in range(begin, length):
        var idx = Int(ids.unsafe_offset(j)[])
        var p = packets.unsafe_offset(idx)[]
        comptime if fast and M == Detailed:
            if (
                prior_fin
                or p.flags & (FIN | RST)
                or max(p.ts, clock)
                >= current.cursor.flow.session.deadline(policy)
            ):
                # Stop before touching p, its interval and its clocks.
                # Preserve the ordinal of the last accepted record.
                word |= SERIAL
                _ = Atomic[UInt32].fetch_add[ordering=.relaxed](
                    control.unsafe_offset(REJECTED), 1
                )
                if not j:
                    mapping.unsafe_offset(i)[] = word
                    mapping.unsafe_offset(Int(n) + i)[] = 0
                    return
                _ = Atomic[UInt32].fetch_add[ordering=.relaxed](
                    control.unsafe_offset(PARTIAL), 1
                )
                accepted = j
                break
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
                    comptime if fast and M == Detailed:
                        mapping.unsafe_offset(i)[] = UInt32.max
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
        comptime if fast and M == Detailed:
            var d = current.cursor.flow.session.direction(p)
            bits |= UInt32(d) << UInt32(j % 8)
            if j % 8 == 7:
                routed.unsafe_offset(start + j // 8)[] = UInt8(bits)
                bits = 0
            current.cursor.track(p, d, intervals, extent)
            ref metrics = rebind[Detailed](current.cursor.flow.metrics)
            metrics.add[False](p, d, current.cursor.flow.session.last)
            _ = current.cursor.flow.session.observe(p, d)
        else:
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
    comptime if fast and M == Detailed:
        current.cursor.opened = True
        current.cursor.previous = Int(ids.unsafe_offset(accepted - 1)[])
        if accepted % 8:
            var j = accepted - 1
            routed.unsafe_offset(start + j // 8)[] = UInt8(bits)
        mapping.unsafe_offset(i)[] = word
        mapping.unsafe_offset(Int(n) + i)[] = UInt32(accepted)
    if not scan_count:
        current.cursor.previous = -1
    # Saved holds only plain numeric state, never pointers into this tile.
    comptime if fast and M == Detailed:
        _copy_core(
            rebind[Saved[Detailed]](saved[]), rebind[Saved[Detailed]](current)
        )
    else:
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
