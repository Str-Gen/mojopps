"""Single-owner flow shards. Only small packet indices cross worker boundaries."""

from std.hash import Hasher
from max.algorithm import parallelize
from packet import Packet
from history import History
from features import Detailed
from session import Metrics, Flow, Policy, SHUTDOWN, OPEN
from capture import Tick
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
    var flow: Flow[Self.M]
    var history: Array[History, 2]

    def __init__(out self, p: Packet, policy: Policy):
        self.flow = Flow[Self.M](p, policy)
        self.history = [History(), History()]

    def update(mut self, p: Packet) -> Int:
        comptime if Self.M == Detailed:
            if p.proto() == 6:
                var d = self.flow.session.direction(p)
                ref m = rebind[Detailed](self.flow.metrics)
                m.dirs[d].retrans += self.history[d].observe(p)
        return self.flow.update(p)


struct Shard[M: Metrics](Movable):
    var index: Dict[Key, Int]
    var live: List[Entry[Self.M]]
    var buf: String
    var packets: Int
    var rows: Int
    var policy: Policy
    var output: Projection
    var earliest: Int64

    def __init__(out self, policy: Policy, output: Projection):
        self.index = {}
        self.live = []
        self.buf = String()
        self.packets = 0
        self.rows = 0
        self.policy = policy
        self.output = output
        self.earliest = Int64.max

    def finish(mut self, i: Int, cause: Int):
        self.output.emit(self.buf, self.live[i].flow, cause)
        self.rows += 1
        var p = self.live[i].flow.session.key
        _ = self.index.pop(Key(p, p.fingerprint()), -1)
        if i != len(self.live) - 1:
            self.live.swap_elements(i, len(self.live) - 1)
            p = self.live[i].flow.session.key
            self.index[Key(p, p.fingerprint())] = i
        _ = self.live.pop()

    def scan(mut self, now: Int64):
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

    def push(mut self, p: Packet, h: UInt32):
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
        var cause = self.live[i].update(p)
        if cause:
            self.finish(i, cause)
            return
        self.earliest = min(
            self.earliest, self.live[i].flow.session.deadline(self.policy)
        )
        if self.live[i].flow.session.snapshot(p.ts, self.policy.early):
            var snapshot = self.live[i].flow.copy()
            self.output.emit(self.buf, snapshot, OPEN)
            self.rows += 1

    def flush(mut self, mut file: FileHandle) raises:
        if self.buf.byte_length():
            file.write_all(self.buf.as_bytes())
            self.buf.resize(0)


struct Table[M: Metrics](Movable):
    var shards: List[Shard[Self.M]]
    var routes: List[List[UInt64]]
    var workers: Int

    def __init__(out self, workers: Int, policy: Policy, output: Projection):
        self.workers = workers
        # Detailed flow state spans many cache lines. More shards keep
        # its working set smaller during each ordered traversal.
        comptime per_worker = 8 if Self.M == Detailed else 2
        var count = min(512, workers * per_worker) if workers > 1 else 1
        self.shards = List[Shard[Self.M]](
            length=count,
            fill_with=lambda i {policy, output}: Shard[Self.M](policy, output),
        )
        self.routes = List[List[UInt64]](
            length=count * workers, fill_with=lambda i: List[UInt64]()
        )

    def batch(mut self, packets: List[Packet], n: Int, ticks: List[Tick]):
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

        parallelize(partition, workers, workers)
        var shards = self.shards.unsafe_ptr()

        # SAFETY: worker s alone touches shard s. Reading producer rows
        # in ascending order preserves capture order even across time jumps.
        def consume(s: Int) {imm}:
            ref shard = shards.unsafe_offset(s)[]
            var t = 0
            for w in range(workers):
                ref route = ptr.unsafe_offset(w * count + s)[]
                shard.packets += len(route)
                for item in route:
                    var i = Int(UInt32(item))
                    while t < len(ticks) and ticks[t].index <= i:
                        shard.scan(ticks[t].ts)
                        t += 1
                    shard.push(packets[i], UInt32(item >> 32))
            while t < len(ticks):
                shard.scan(ticks[t].ts)
                t += 1

        parallelize(consume, count, workers)

    def flush(mut self, mut file: FileHandle) raises:
        for k in range(len(self.shards)):
            ref shard = self.shards[k]
            shard.flush(file)

    def close(
        mut self, ts: Int64, mut file: FileHandle
    ) raises -> Tuple[Int, Int]:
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
                ref flow = shard.live[j].flow
                var cause = flow.session.expired(ts, shard.policy)
                shard.output.emit(shard.buf, flow, cause if cause else SHUTDOWN)

        while offset < remaining:
            parallelize(export_wave, count, workers)
            for k in range(count):
                shards.unsafe_offset(k)[].flush(file)
            offset += wave
        return packets, rows
