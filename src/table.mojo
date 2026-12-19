"""Single-owner flow shards. Only small packet indices cross worker boundaries."""

from parquet import Output, RowBuffer
from std.hash import Hasher
from std.sys import size_of, simd_width_of
from std.sys.intrinsics import prefetch
from std.bit import next_power_of_two
from std.math import ceildiv
from schedule import distribute
from packet import Packet
from history import History
from features import Detailed
from session import Metrics, Flow, Policy, SHUTDOWN, OPEN
from capture import Tick, Frame
from unsw import Unsw, Connection, write_connections
from export import Projection


@fieldwise_init
struct Key(Equatable, Hashable, TrivialRegisterPassable):
    var p: Packet
    var hash_code: UInt32

    def __hash__[H: Hasher](self, mut hasher: H):
        self.hash_code.__hash__(hasher)

    def __eq__(self, other: Self) -> Bool:
        return self.p.matches(other.p)


struct Entry[M: Metrics](Copyable):
    # Only the retransmission-aware families need sequence histories.
    comptime HISTORY_SLOTS = 2 if Self.M == Detailed or Self.M == Unsw else 0

    var flow: Flow[Self.M]
    var history: Array[History, Self.HISTORY_SLOTS]

    def __init__(out self, p: Packet, policy: Policy):
        self.flow = Flow[Self.M](p, policy)
        self.history = Array[History, Self.HISTORY_SLOTS](
            fill_with=lambda i: History()
        )

    def update(mut self, p: Packet, data: ImmSpan[UInt8, _]) -> Int:
        comptime if Self.M == Detailed:
            if p.proto() == 6:
                var d = self.flow.session.direction(p)
                ref m = rebind[Detailed](self.flow.metrics)
                m.dirs[d].retrans += self.history[d].observe(p)
        elif Self.M == Unsw:
            var d = self.flow.session.direction(p)
            ref u = rebind[Unsw](self.flow.metrics)
            u.inspect(self.flow.session.key, p, d, data)
            if p.proto() == 6:
                u.dirs[d].retrans += self.history[d].observe(p)
        return self.flow.update(p)


struct Shard[M: Metrics](Movable):
    var index: Dict[Key, Int]
    var live: List[Entry[Self.M]]
    var buf: RowBuffer
    var packets: Int
    var rows: Int
    var policy: Policy
    var output: Projection
    var earliest: Int64
    var pending: List[Connection]
    var watermark: Int64
    var late: Bool

    def __init__(out self, policy: Policy, output: Projection):
        self.index = {}
        self.live = []
        self.buf = RowBuffer()
        self.packets = 0
        self.rows = 0
        self.policy = policy
        self.output = output
        self.earliest = Int64.max
        self.pending = []
        self.watermark = Int64.min
        self.late = False

    def emit(mut self, i: Int, cause: Int):
        if self.output.discard:
            return
        ref flow = self.live[i].flow
        comptime if Self.M == Unsw:
            self.late |= flow.session.last < self.watermark
            self.pending.append(
                Connection(
                    rebind[Flow[Unsw]](flow),
                    cause,
                    self.output.clean,
                    self.output.binary,
                )
            )
        else:
            if cause == OPEN:
                # Finalization closes active and bulk periods. Never apply
                # it to the live state of a cumulative snapshot.
                var snapshot = flow.copy()
                self.output.emit(self.buf, snapshot, cause)
            else:
                self.output.emit(self.buf, flow, cause)

    def finish(mut self, i: Int, cause: Int):
        self.emit(i, cause)
        self.rows += 1
        var p = self.live[i].flow.session.key
        _ = self.index.pop(Key(p, p.fingerprint()), -1)
        if i != len(self.live) - 1:
            self.live.swap_elements(i, len(self.live) - 1)
            p = self.live[i].flow.session.key
            self.index[Key(p, p.fingerprint())] = i
        _ = self.live.pop()

    def scan(mut self, now: Int64):
        self.expire(now)
        comptime if Self.M == Unsw:
            self.watermark = max(
                self.watermark, now - min(self.policy.active, self.policy.idle)
            )

    def expire(mut self, now: Int64):
        # A stale lower bound may cause one extra scan. It can never delay
        # expiry, even for an out-of-order packet that moves first earlier.
        if now < self.earliest:
            return
        self.earliest = Int64.max
        var i = len(self.live)
        while i:
            i -= 1
            var cause = self.live[i].flow.session.expired(now, self.policy)
            if cause:
                self.finish(i, cause)
            else:
                self.earliest = min(
                    self.earliest,
                    self.live[i].flow.session.deadline(self.policy),
                )

    def push(mut self, p: Packet, h: UInt32, data: ImmSpan[UInt8, _]):
        var key = Key(p, h)
        var i = self.index.get(key, -1)
        if i >= 0:
            var reason = self.live[i].flow.session.expired(p.ts, self.policy)
            if reason:
                self.finish(i, reason)
                i = -1
        if i < 0:
            i = len(self.live)
            self.index[key] = i
            self.live.append(Entry[Self.M](p, self.policy))
        var cause = self.live[i].update(p, data)
        if cause:
            self.finish(i, cause)
            return
        self.earliest = min(
            self.earliest, self.live[i].flow.session.deadline(self.policy)
        )
        if self.live[i].flow.session.snapshot(p.ts, self.policy.early):
            self.emit(i, OPEN)
            self.rows += 1

    def flush(mut self, mut file: Output) raises:
        if self.buf.byte_count():
            file.write(self.buf)
            self.buf.clear()


struct Table[M: Metrics](Movable):
    var shards: List[Shard[Self.M]]
    var routes: List[List[UInt64]]
    var workers: Int
    var pending: List[Connection]
    var watermark: Int64

    def __init__(out self, workers: Int, policy: Policy, output: Projection):
        self.workers = workers
        self.pending = []
        self.watermark = Int64.min
        # A shard holding larger entries needs fewer keys to fill a cache.
        # Split in proportion to entry size, rounded to whole packet slots.
        comptime per_worker = Int(
            next_power_of_two(
                UInt32(ceildiv(size_of[Entry[Self.M]](), size_of[Packet]()))
            )
        )
        var count = min(1024, workers * per_worker) if workers > 1 else 1
        self.shards = List[Shard[Self.M]](
            length=count,
            fill_with=lambda i {policy, output}: Shard[Self.M](policy, output),
        )
        self.routes = List[List[UInt64]](
            length=count * workers, fill_with=lambda i: List[UInt64]()
        )

    def batch_hint(self, initial: Int) -> Int:
        # Revisit a key several times per traversal when the open table
        # outgrows cache. Keep batch storage comparable to live flow state,
        # including a speculative frame, the checked frame and a route.
        comptime cost = size_of[Packet]() + 2 * size_of[Frame]() + size_of[
            UInt64
        ]()
        var live = 0
        for i in range(len(self.shards)):
            live += len(self.shards[i].live)
        var hint = live * size_of[Entry[Self.M]]() // cost
        return min(initial * 8, max(initial, hint))

    def batch(
        mut self,
        packets: List[Packet],
        n: Int,
        ticks: List[Tick],
        frames: ImmSpan[Frame, _],
        raw: ImmSpan[UInt8, _],
    ):
        var workers = min(self.workers, max(1, n // 1024))
        var count = len(self.shards)
        var ptr = self.routes.unsafe_ptr()

        # SAFETY: each producer has a disjoint row of 'count' lists.
        # The parallel calls join before we read the lists or resize them.
        def partition(w: Int) {imm}:
            var row = ptr.unsafe_offset(w * count)
            for s in range(count):
                row.unsafe_offset(s)[].clear()
            for i in range(w * n // workers, (w + 1) * n // workers):
                ref p = packets[i]
                if p.kind:
                    var h = p.fingerprint()
                    var s = (Int(h) * count) >> 32
                    row.unsafe_offset(s)[].append((UInt64(h) << 32) | UInt64(i))

        distribute(partition, workers, workers)
        var shards = self.shards.unsafe_ptr()

        # SAFETY: worker s alone touches shard s. Reading producer rows
        # in ascending order preserves capture order even across time jumps.
        def consume(s: Int) {imm}:
            ref shard = shards.unsafe_offset(s)[]
            var t = 0
            for w in range(workers):
                ref route = ptr.unsafe_offset(w * count + s)[]
                shard.packets += len(route)
                # Bring future, noncontiguous packet headers into cache.
                # Prefetch a vector-width of route indices ahead.
                comptime look = simd_width_of[DType.uint32]()
                for j in range(len(route)):
                    if j + look < len(route):
                        var nxt = Int(UInt32(route[j + look]))
                        prefetch(
                            packets.unsafe_ptr()
                            .unsafe_offset(nxt)
                            .unsafe_bitcast[UInt8]()
                        )
                    var item = route[j]
                    var i = Int(UInt32(item))
                    while t < len(ticks) and ticks[t].index <= i:
                        shard.scan(ticks[t].ts)
                        t += 1
                    ref p = packets[i]
                    var payload = raw[:0]
                    comptime if Self.M == Unsw:
                        if p.proto() == 6 and p.detail:
                            var start = Int(frames[i].offset) + Int(p.detail)
                            payload = raw[start : start + Int(p.payload)]
                    shard.push(p, UInt32(item >> 32), payload)
            while t < len(ticks):
                shard.scan(ticks[t].ts)
                t += 1

        distribute(consume, count, workers)

    def flush(mut self, mut file: Output) raises:
        for k in range(len(self.shards)):
            ref shard = self.shards[k]
            shard.flush(file)
        comptime if Self.M == Unsw:
            # All shards have now consumed the same capture-clock events.
            if self.shards[0].watermark > self.watermark:
                self.collect(file, False)

    def collect(mut self, mut file: Output, final: Bool) raises:
        self.watermark = self.shards[0].watermark
        for i in range(len(self.shards)):
            ref shard = self.shards[i]
            if shard.late:
                raise Error(
                    "UNSW-NB15 flow ended before the export watermark. Order"
                    " the capture by timestamp."
                )
            var part = List[Connection]()
            swap(part, shard.pending)
            self.pending.extend(part^)
        write_connections(self.pending, self.watermark, final, file)

    def close(mut self, ts: Int64, mut file: Output) raises -> Tuple[Int, Int]:
        var packets = 0
        var rows = 0
        var shards = self.shards.unsafe_ptr()
        var count = len(self.shards)
        var workers = self.workers
        # Parallel formatting in bounded waves. Output stays single-writer.
        var offset = 0
        var wave = workers * 512 // count
        var remaining = 0
        for k in range(count):
            ref shard = self.shards[k]
            packets += shard.packets
            rows += shard.rows + len(shard.live)
            remaining = max(remaining, len(shard.live))

        def export_wave(k: Int) {imm}:
            # SAFETY: each task owns one distinct, stable shard.
            ref shard = shards.unsafe_offset(k)[]
            var stop = min(offset + wave, len(shard.live))
            for j in range(offset, stop):
                var cause = shard.live[j].flow.session.expired(ts, shard.policy)
                shard.emit(j, cause if cause else SHUTDOWN)

        var buffers = List[RowBuffer]()
        if len(file.columns) and remaining:
            buffers = List[RowBuffer](
                length=count, fill_with=lambda i: RowBuffer()
            )
        while offset < remaining:
            distribute(export_wave, count, workers)
            if len(buffers):
                # Transfer completed buffers in shard order and return their
                # allocations only after all column workers have joined.
                for k in range(count):
                    swap(shards.unsafe_offset(k)[].buf, buffers[k])
                file.write_batch(Span(buffers))
                for k in range(count):
                    buffers[k].clear()
                    swap(shards.unsafe_offset(k)[].buf, buffers[k])
            else:
                for k in range(count):
                    shards.unsafe_offset(k)[].flush(file)
            offset += wave
        comptime if Self.M == Unsw:
            self.collect(file, True)
        return packets, rows
