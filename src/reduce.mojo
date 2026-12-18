"""One ordered reducer per independent key. No global lock on flow state."""

from max.gpu import global_idx
from std.atomic import Atomic
from std.sys import size_of
from group import Bytes, MutableBytes, Input, Output
from capture import Tick
from session import Metrics, Flow, Policy, Session, SHUTDOWN, OPEN
from history import Interval, Scratch
from features import Detailed
from packet import Packet


@fieldwise_init
struct Result[M: Metrics](Copyable):
    var flow: Flow[Self.M]
    var cause: Int64


def save[
    M: Metrics, //
](
    flow: Flow[M],
    cause: Int,
    results: MutableBytes,
    rows: Output,
    capacity: UInt32,
):
    var i = Atomic[UInt32].fetch_add(rows, 1)
    # SAFETY: each output slot is initialized once. If a batch fills
    # the arena the host retries without publishing a partial result.
    if i < capacity:
        results.unsafe_bitcast[Result[M]]().unsafe_offset(Int(i)).unsafe_write(
            Result[M](flow.copy(), Int64(cause))
        )


def scan_between(
    session: Session,
    policy: Policy,
    ticks: ImmPointer[Tick, _],
    n: Int,
    after: Int,
    through: Int,
) -> Int:
    # Scan timestamps and frame indices are both monotonic even if the
    # capture clock jumps. The *first* eligible scan decides active vs idle.
    # SAFETY: [0,n) is the host-supplied array of capture-wide scans.
    var deadline = session.deadline(policy)
    if not n or ticks.unsafe_offset(n - 1)[].ts < deadline:
        return OPEN
    var lo = 0
    var hi = n
    while lo < hi:
        var mid = (lo + hi) // 2
        var tick = ticks.unsafe_offset(mid)[]
        if tick.index <= after or tick.ts < deadline:
            lo = mid + 1
        else:
            hi = mid
    if lo < n and ticks.unsafe_offset(lo)[].index <= through:
        return session.expired(ticks.unsafe_offset(lo)[].ts, policy)
    return OPEN


def reduce_flows[
    M: Metrics, row_bytes: Int
](
    data: Bytes,
    order: Input,
    groups: Input,
    counts: Input,
    starts: Input,
    scans: Bytes,
    history: MutableBytes,
    results: MutableBytes,
    rows: Output,
    n: UInt32,
    scan_count: UInt32,
    final_ts: Int64,
    active: Int64,
    idle: Int64,
    early: Int64,
    capacity: UInt32,
):
    comptime assert size_of[Result[M]]() == row_bytes
    var i = global_idx.x
    if i >= Int(n):
        return
    # SAFETY: group, order and history segments are indexed by the
    # exclusive offsets from allocate_runs. Each group owns count interval
    # slots, sufficient even for disjoint sequences in both directions.
    var slot = Int(groups.unsafe_offset(i)[])
    var base = Int(starts.unsafe_offset(slot)[])
    var count = Int(counts.unsafe_offset(slot)[])
    var ids = order.unsafe_offset(base)
    var packets = data.unsafe_bitcast[Packet]()
    var ticks = scans.unsafe_bitcast[Tick]()
    var policy = Policy(active, idle, early)
    var flow = Flow[M](packets.unsafe_offset(Int(ids[]))[], policy)
    var opened = False
    var previous = -1
    var intervals = history.unsafe_bitcast[Interval]()
    var sizes = SIMD[DType.int32, 2](0)
    for j in range(count):
        var idx = Int(ids.unsafe_offset(j)[])
        var p = packets.unsafe_offset(idx)[]
        var cause = OPEN
        if opened:
            cause = scan_between(
                flow.session, policy, ticks, Int(scan_count), previous, idx
            )
        previous = idx
        if opened and not cause:
            cause = flow.session.expired(p.ts, policy)
        if cause:
            save(flow, cause, results, rows, capacity)
            opened = False
        if not opened:
            flow = Flow[M](p, policy)
            sizes = 0
            opened = True
        comptime if M == Detailed:
            if p.proto() == 6:
                var d = flow.session.direction(p)
                var tmp = Scratch(
                    intervals.unsafe_offset(base + d * (count - 1)),
                    1 - 2 * d,
                    Int(sizes[d]),
                )
                ref m = rebind[Detailed](flow.metrics)
                m.dirs[d].retrans += tmp.observe(p)
                sizes[d] = Int32(tmp.n)
        cause = flow.update(p)
        if cause:
            save(flow, cause, results, rows, capacity)
            opened = False
        elif flow.session.snapshot(p.ts, early):
            save(flow, OPEN, results, rows, capacity)
    if opened:
        var cause = scan_between(
            flow.session, policy, ticks, Int(scan_count), previous, Int.max
        )
        if not cause:
            cause = flow.session.expired(final_ts, policy)
        save(flow, cause if cause else SHUTDOWN, results, rows, capacity)
