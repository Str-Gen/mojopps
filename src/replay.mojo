"""Stable partitioning for captures exceeding resident record limits."""

from std.math import ceildiv
from std.sys import size_of
from std.time import perf_counter
from max.algorithm import parallelize
from max.gpu.host import DeviceContext
from backend import CPU, GPU, Staging
from device import DeviceStats
from capture import Frame, Reader, Tick
from exchange import Buffer
from flywheel import FileWindows
from packet import Packet


struct Owner(Movable):
    """One bounded device destination and one reusable upload slot."""

    var ctx: DeviceContext[]
    var data: Buffer
    var buffer: Staging[Packet]
    var ticks: List[Tick]
    var capacity: Int
    var used: Int

    def __init__(
        out self, ctx: DeviceContext[], count: Int, batch: Int, events: Int
    ) raises:
        self.ctx = ctx.copy()
        self.capacity = count
        self.used = 0
        self.buffer = Staging[Packet](ctx, min(count, batch))
        self.ticks = List[Tick](capacity=events if count else 0)
        self.data = ctx.enqueue_create_buffer[.uint8](
            max(count, 1) * size_of[Packet]()
        )
        if count == 0:
            # One invalid record permits a uniform launch for an idle peer.
            self.data.enqueue_fill(0)

    def seal(mut self, count: Int) raises:
        """Check speculative storage before publishing the first pair."""
        if self.used != count or self.used > self.capacity:
            raise Error("Routing count differs from first stripe")
        if not count and self.capacity:
            self.data.create_sub_buffer[.uint8](
                0, size_of[Packet]()
            ).enqueue_fill(0)
            self.ticks.clear()

    def prepare(mut self, count: Int) raises:
        if count > self.capacity - self.used:
            raise Error("Capture changed between routing passes")
        # No growth beyond the original registered storage. The lane prefix
        # sums below cover the entire initialized prefix without gaps.
        self.buffer.data.resize(unsafe_uninit_length=count)

    def submit(mut self) raises:
        var count = len(self.buffer.data)
        if count:
            comptime stride = size_of[Packet]()
            var dst = self.data.create_sub_buffer[.uint8](
                self.used * stride, count * stride
            )
            self.ctx.enqueue_copy(
                dst, self.buffer.data.unsafe_ptr().unsafe_bitcast[UInt8]()
            )
            self.used += count


@fieldwise_init
struct Leading(Movable):
    """The first ordered owner pair, held through the workspace check."""

    var left: Owner
    var right: Owner


struct Census(Movable):
    """Exact counts for planning and the invariants checked after each pass."""

    var leading: Optional[Leading]
    var counts: List[Int]
    var records: Int
    var events: Int
    var last: Int64
    var end: Int
    var truncated: Bool
    var maximum: Int
    var visits: Int
    var frame_s: Float64
    var decode_s: Float64
    var indexed: Int
    var stats: DeviceStats

    def __init__(out self, buckets: Int, profile: Bool):
        self.leading = None
        self.counts = List[Int](length=buckets, fill=0)
        self.records = 0
        self.events = 0
        self.last = 0
        self.end = 0
        self.truncated = False
        self.maximum = 0
        self.visits = 0
        self.frame_s = 0
        self.decode_s = 0
        self.indexed = 0
        self.stats = DeviceStats()
        self.stats.stages.enabled = profile

    def verify(
        self, reader: Reader, seen: Int, events: Int, left: Owner, right: Owner
    ) raises:
        if (
            seen != self.records
            or events != self.events
            or left.used != left.capacity
            or right.used != right.capacity
            or reader.last != self.last
            or reader.pos != self.end
            or reader.truncated != self.truncated
        ):
            raise Error("Capture changed between routing passes")


trait Distributor(Deinitable, Movable):
    """Count first. A successful replay must deliver complete ordered keys."""

    comptime ON_HOST: Bool

    def scratch(self) -> Int:
        ...

    def count(
        mut self, gpu: GPU, mut file: FileWindows, mut log: Census
    ) raises:
        ...

    def route(
        mut self,
        gpu: GPU,
        mut file: FileWindows,
        mut log: Census,
        a: Int,
        b: Int,
        mut left: Owner,
        mut right: Owner,
    ) raises:
        ...


@inline(.always)
def bucket(p: Packet, size: UInt32) -> UInt32:
    """Invalid frames advance the clock but never belong to a key range."""
    if p.kind:
        return UInt32((UInt64(p.fingerprint()) * UInt64(size)) >> 32)
    return size


struct Router(Distributor):
    """Keep only one host batch, per-worker counts and the global histogram.

    First count each hash range. Later scans gather only complete keys in
    the current range pair. Every scan still sees every expiration event.
    """

    comptime ON_HOST = True

    var _frames: List[Frame]
    var _packets: List[Packet]
    var _buckets: List[UInt16]
    var _hist: List[Int]
    var _size: Int
    var _pitch: Int
    var _workers: Int
    var _batch: Int
    var _interval: Int64
    var _wire: Bool

    def __init__(
        out self,
        buckets: Int,
        batch: Int,
        workers: Int,
        interval: Int64,
        wire: Bool,
    ):
        self._batch = batch
        self._workers = workers
        self._interval = interval
        self._wire = wire
        self._frames = List[Frame](capacity=batch)
        self._packets = List[Packet](unsafe_uninit_length=batch)
        self._buckets = List[UInt16](unsafe_uninit_length=batch)
        self._size = buckets
        self._pitch = max(16, buckets)
        self._hist = List[Int](length=self._pitch * workers, fill=0)

    def scratch(self) -> Int:
        return 0

    def _read(
        mut self, mut file: FileWindows, mut reader: Reader, mut log: Census
    ) raises -> Int:
        var start = perf_counter()
        var base = reader.pos
        reader.fill(
            file, self._frames, self._batch, self._interval, self._workers
        )
        log.frame_s += perf_counter() - start
        var n = len(self._frames)
        if not n:
            return 0
        log.maximum = max(n, log.maximum)
        log.visits += n
        start = perf_counter()
        CPU().run[False](file, base, self._frames, self._packets, self._workers)
        var lanes = min(self._workers, ceildiv(n, 2048))
        var pitch = self._pitch
        var size = self._size
        var hist = self._hist.unsafe_ptr()
        var packets = self._packets.unsafe_ptr()
        var ids = self._buckets.unsafe_ptr()

        def classify(w: Int) {imm}:
            # SAFETY: disjoint contiguous input intervals. Lane w owns
            # histogram row w. No pointer outlives the synchronous join.
            var row = hist.unsafe_offset(w * pitch)
            for b in range(size):
                row.unsafe_offset(b)[] = 0
            for i in range(w * n // lanes, (w + 1) * n // lanes):
                var p = packets.unsafe_offset(i)[]
                var b = Int(bucket(p, UInt32(size)))
                if b < size:
                    row.unsafe_offset(b)[] += 1
                ids.unsafe_offset(i)[] = UInt16(b)

        parallelize(classify, lanes, lanes)
        log.decode_s += perf_counter() - start
        return lanes

    def count(
        mut self, gpu: GPU, mut file: FileWindows, mut log: Census
    ) raises:
        var reader = Reader(file, self._wire)
        while reader.pos < file.size:
            var lanes = self._read(file, reader, log)
            for w in range(lanes):
                for b in range(self._size):
                    log.counts[b] += self._hist[w * self._pitch + b]
            log.records += len(self._frames)
            log.events += len(reader.ticks)
            if reader.truncated:
                break
        log.last = reader.last
        log.truncated = reader.truncated
        log.end = reader.pos

    def _prefix(mut self, lanes: Int, bucket: Int) -> Int:
        var count = 0
        if bucket < self._size:
            for w in range(lanes):
                var i = w * self._pitch + bucket
                var n = self._hist[i]
                self._hist[i] = count
                count += n
        return count

    def _send(
        mut self,
        lanes: Int,
        ticks: List[Tick],
        a: Int,
        b: Int,
        mut left: Owner,
        mut right: Owner,
    ) raises:
        var n = len(self._frames)
        left.prepare(self._prefix(lanes, a))
        right.prepare(self._prefix(lanes, b))
        var out0 = left.buffer.data.unsafe_ptr()
        var out1 = right.buffer.data.unsafe_ptr()
        var src = self._packets.unsafe_ptr()
        var ids = self._buckets.unsafe_ptr()
        var start = self._hist.unsafe_ptr()
        var pitch = self._pitch
        var dual = b < self._size

        def pack(w: Int) {imm}:
            # SAFETY: prefix sums reserve disjoint ranges sorted by lane.
            # Each worker scans in capture order. The skipped-frame marker
            # is outside both owner ranges, including in single-device mode.
            var i = start.unsafe_offset(w * pitch + a)[]
            var j = start.unsafe_offset(w * pitch + b)[] if dual else 0
            for k in range(w * n // lanes, (w + 1) * n // lanes):
                var slot = Int(ids.unsafe_offset(k)[])
                if slot == a:
                    out0.unsafe_offset(i).unsafe_write(src.unsafe_offset(k)[])
                    i += 1
                elif dual and slot == b:
                    out1.unsafe_offset(j).unsafe_write(src.unsafe_offset(k)[])
                    j += 1

        parallelize(pack, lanes, lanes)
        var i = left.used
        var j = right.used
        try:
            left.submit()
            right.submit()
            # Project every original scan, even scans on invalid packets
            # and repeated boundaries after the last packet on this owner.
            var k = 0
            for t in ticks:
                while k < t.index:
                    var slot = Int(self._buckets[k])
                    i += Int(slot == a)
                    j += Int(dual and slot == b)
                    k += 1
                if left.capacity:
                    left.ticks.append(Tick(i, t.ts))
                if right.capacity:
                    right.ticks.append(Tick(j, t.ts))
        finally:
            # Both uploads borrow the current slots. Drain both streams
            # even if submission or the first synchronization fails.
            try:
                if len(left.buffer.data):
                    left.ctx.synchronize()
            finally:
                if len(right.buffer.data):
                    right.ctx.synchronize()

    def route(
        mut self,
        gpu: GPU,
        mut file: FileWindows,
        mut log: Census,
        a: Int,
        b: Int,
        mut left: Owner,
        mut right: Owner,
    ) raises:
        var reader = Reader(file, self._wire)
        var seen = 0
        var events = 0
        while reader.pos < file.size:
            var lanes = self._read(file, reader, log)
            seen += len(self._frames)
            events += len(reader.ticks)
            if events > log.events:
                raise Error("Capture changed between routing passes")
            if lanes:
                var start = perf_counter()
                self._send(lanes, reader.ticks, a, b, left, right)
                log.decode_s += perf_counter() - start
            if reader.truncated:
                break
        log.verify(reader, seen, events, left, right)
