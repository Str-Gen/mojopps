"""One ordered reducer per independent key. No global lock on flow state."""

from max.gpu import global_idx
from std.atomic import Atomic
from std.sys import size_of, is_gpu
from std.memory import unsafe_memset
from group import Bytes, MutableBytes, Input, Output
from capture import Tick
from session import Metrics, Flow, Policy, Session, SHUTDOWN, OPEN
from history import Interval, Scratch, MAX_INTERVALS
from features import Detailed
from packet import Packet, FIN, RST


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
        # Clear padding on the host only for slots actually transferred.
        comptime if not is_gpu():
            comptime stride = size_of[Result[M]]()
            unsafe_memset(results.unsafe_offset(Int(i) * stride), 0, stride)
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


struct RunBounds(TrivialRegisterPassable):
    """Conservative bounds for processing a run without a session boundary."""

    var earliest: Int64
    var latest: Int64
    var flags: UInt8

    def __init__(out self, session: Session):
        self.earliest = session.first
        self.latest = session.last
        self.flags = 0

    def include(mut self, p: Packet):
        self.earliest = min(self.earliest, p.ts)
        self.latest = max(self.latest, p.ts)
        self.flags |= p.flags

    def uninterrupted(self, session: Session, policy: Policy) -> Bool:
        # First can move earlier but last can only increase. The caller
        # includes even the last skipped-record scan in the upper bound.
        return (
            not policy.early
            and not (self.flags & (FIN | RST))
            and session.peers[0].fin_end < 0
            and session.peers[1].fin_end < 0
            and self.latest
            < min(self.earliest + policy.active, session.last + policy.idle)
        )


struct Cursor[M: Metrics](Copyable):
    """State at a boundary in a single bidirectional key's ordered run."""

    var flow: Flow[Self.M]
    var sizes: SIMD[DType.int32, 2]
    var previous: Int
    var opened: Bool
    var heads: SIMD[DType.uint16, 2]

    @inline(.always)
    def __init__(out self, first: Packet, policy: Policy):
        self.flow = Flow[Self.M](first, policy)
        self.sizes = 0
        self.heads = 0
        self.previous = -1
        self.opened = False

    def history_extent(self, side: Int) -> Int:
        # A merge may shrink a rotated history without restoring a contiguous
        # prefix. All physical slots were initialized before the first turn.
        return MAX_INTERVALS if self.heads[side] else Int(self.sizes[side])

    @inline(.always)
    def track(
        mut self,
        p: Packet,
        d: Int,
        intervals: MutPointer[Interval, MutUntrackedOrigin],
        extent: Int,
    ):
        comptime if Self.M == Detailed:
            if p.proto() == 6:
                var tmp = Scratch(
                    intervals.unsafe_offset(d * (extent - 1)),
                    1 - 2 * d,
                    Int(self.sizes[d]),
                    Int(self.heads[d]),
                )
                ref m = rebind[Detailed](self.flow.metrics)
                var added = tmp.observe(p)
                comptime for side in range(2):
                    if d == side:
                        m.dirs[side].retrans += added
                self.sizes[d] = Int32(tmp.n)
                self.heads[d] = UInt16(tmp.head)

    @inline(.always)
    def step(
        mut self,
        p: Packet,
        idx: Int,
        policy: Policy,
        ticks: ImmPointer[Tick, _],
        n: Int,
        intervals: MutPointer[Interval, MutUntrackedOrigin],
        extent: Int,
        results: MutableBytes,
        rows: Output,
        capacity: UInt32,
    ):
        var cause = OPEN
        if self.opened:
            cause = scan_between(
                self.flow.session, policy, ticks, n, self.previous, idx
            )
        self.previous = idx
        if self.opened and not cause:
            cause = self.flow.session.expired(p.ts, policy)
        if cause:
            save(self.flow, cause, results, rows, capacity)
            self.opened = False
        if not self.opened:
            self.flow = Flow[Self.M](p, policy)
            self.sizes = 0
            self.heads = 0
            self.opened = True
        comptime if Self.M == Detailed:
            if p.proto() == 6:
                self.track(p, self.flow.session.direction(p), intervals, extent)
        cause = self.flow.update(p)
        if cause:
            save(self.flow, cause, results, rows, capacity)
            self.opened = False
        elif self.flow.session.snapshot(p.ts, policy.early):
            save(self.flow, OPEN, results, rows, capacity)

    @inline(.always)
    def finish_cause(
        mut self,
        policy: Policy,
        ticks: ImmPointer[Tick, _],
        n: Int,
        last: Int64,
        final: Bool,
    ) -> Int:
        """Consume the remaining scans and return the reason for one export.

        Leave the numeric flow intact for the caller to publish. The next
        update of a closed cursor initializes a new session.
        """
        var after = self.previous
        self.previous = -1
        if self.opened:
            var cause = scan_between(
                self.flow.session, policy, ticks, n, after, Int.max
            )
            if final and not cause:
                cause = self.flow.session.expired(last, policy)
            if cause or final:
                self.opened = False
                return cause if cause else SHUTDOWN
        return OPEN

    @inline(.always)
    def finish(
        mut self,
        policy: Policy,
        ticks: ImmPointer[Tick, _],
        n: Int,
        last: Int64,
        final: Bool,
        results: MutableBytes,
        rows: Output,
        capacity: UInt32,
    ):
        var cause = self.finish_cause(policy, ticks, n, last, final)
        if cause:
            save(self.flow, cause, results, rows, capacity)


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
    var state = Cursor[M](packets.unsafe_offset(Int(ids[]))[], policy)
    var intervals = history.unsafe_bitcast[Interval]()
    comptime if M == Detailed:
        intervals = intervals.unsafe_offset(base)
    for j in range(count):
        var idx = Int(ids.unsafe_offset(j)[])
        state.step(
            packets.unsafe_offset(idx)[],
            idx,
            policy,
            ticks,
            Int(scan_count),
            intervals,
            count,
            results,
            rows,
            capacity,
        )
    state.finish(
        policy, ticks, Int(scan_count), final_ts, True, results, rows, capacity
    )
