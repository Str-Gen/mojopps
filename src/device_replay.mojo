"""Bounded decode and stable compaction of one key range per device."""

from std.atomic import Atomic
from std.math import ceildiv
from std.sys import size_of
from std.time import perf_counter
from max.gpu import WARP_SIZE, block_idx, global_idx, thread_idx
from max.gpu.host import DeviceContext, DeviceBuffer
from max.gpu.primitives import block
from backend import GPU, Staging
from capture import Frame, Reader, Tick
from exchange import Buffer, Link
from flywheel import FileWindows
from framing import IndexScratch, try_window
from group import Bytes, MutableBytes, Input, Output
from packet import Packet
from partition import scatter_records
from replay import Census, Distributor, Leading, Owner, bucket

comptime _WIDTH = 4 * WARP_SIZE
comptime _STRIDE = size_of[Packet]()
comptime _SHIFT = 15
comptime _MASK = (1 << _SHIFT) - 1
comptime _WordBuffer = DeviceBuffer[DType.uint32]


def _histogram(
    data: Bytes, rows: Output, n: UInt32, buckets: UInt32, mask: UInt32
):
    var i = global_idx.x
    if i < Int(n):
        var slot = bucket(
            data.unsafe_bitcast[Packet]().unsafe_offset(i)[], buckets
        )
        if slot < buckets:
            # Spread even a single elephant over many independent counters.
            var index = slot * (mask + 1) + (UInt32(i) & mask)
            _ = Atomic[UInt32].fetch_add[ordering=.relaxed](
                rows.unsafe_offset(Int(index)), 1
            )


def _classify(
    data: Bytes,
    ranks: Output,
    sizes: Output,
    n: UInt32,
    buckets: UInt32,
    left: UInt32,
    right: UInt32,
):
    # A packed sum suffices for two exclusive ranks within one workgroup.
    # The upper two bits of a rank record select skip, left or right.
    comptime assert _WIDTH <= _MASK
    var i = global_idx.x
    var inc: UInt32 = 0
    var selection: UInt32 = 0
    if i < Int(n):
        var slot = bucket(
            data.unsafe_bitcast[Packet]().unsafe_offset(i)[], buckets
        )
        if slot == left:
            inc = 1
            selection = 1
        elif slot == right and right < buckets:
            inc = 1 << _SHIFT
            selection = 2
    var end = block.prefix_sum[block_size=_WIDTH](inc)
    if i < Int(n):
        ranks.unsafe_offset(i)[] = (end - inc) | (selection << 30)
    if thread_idx.x == _WIDTH - 1:
        sizes.unsafe_offset(block_idx.x)[] = end


def _events(
    ranks: Input, indices: Input, sizes: Output, base: UInt32, n: UInt32
):
    var i = global_idx.x
    if i < Int(n):
        # The host checked that each event precedes an initialized frame.
        var k = Int(indices.unsafe_offset(i)[])
        sizes.unsafe_offset(Int(base) + i)[] = ranks.unsafe_offset(k)[]


def _pack(
    data: Bytes,
    ranks: Input,
    offsets: Input,
    out0: MutableBytes,
    out1: MutableBytes,
    n: UInt32,
):
    var i = global_idx.x
    var route = UInt32.max
    if i < Int(n):
        var rank = ranks.unsafe_offset(i)[]
        var base = offsets.unsafe_offset(2 * block_idx.x)
        if rank >> 30 == 1:
            route = base[] + (rank & _MASK)
        elif rank >> 30 == 2:
            route = (1 << 31) | (
                base.unsafe_offset(1)[] + ((rank >> _SHIFT) & _MASK)
            )
    scatter_records[True](data, out0, out1, 0, n, route)


struct Batch(Movable):
    """Reuse a single device packet allocation for each bounded input pass."""

    var reader: Reader
    var frames: Staging[Frame]
    var packets: Buffer
    var ticks: List[Tick]
    var workspace: Optional[IndexScratch]
    var capacity: Int

    def __init__(
        out self,
        ctx: DeviceContext[],
        mut file: FileWindows,
        n: Int,
        wire: Bool,
    ) raises:
        self.reader = Reader(file, wire)
        self.frames = Staging[Frame](ctx, n)
        self.packets = ctx.enqueue_create_buffer[.uint8](n * _STRIDE)
        self.ticks = []
        self.capacity = n
        self.workspace = None

    def read(
        mut self,
        gpu: GPU,
        mut file: FileWindows,
        mut log: Census,
        scan: Int64,
        workers: Int,
        counting: Bool,
    ) raises -> Int:
        self.ticks.clear()
        var start = perf_counter()
        var base = self.reader.pos
        var n = 0
        if self.reader.can_segment() and scan and file.method != "mmap":
            file.prefetch(base)
            n = try_window(
                gpu.ctx,
                file,
                self.reader,
                self.packets,
                self.capacity,
                0,
                scan,
                self.ticks,
                log.stats.stages,
                self.workspace,
            )
        if n:
            if counting:
                log.indexed += n
        else:
            # Exact host framing handles pcapng, damaged or ambiguous
            # windows and intervals of zero. Decode still runs on device.
            self.reader.fill(
                file, self.frames.data, self.capacity, scan, workers
            )
            swap(self.ticks, self.reader.ticks)
            n = len(self.frames.data)
            log.frame_s += perf_counter() - start
            start = perf_counter()
            if n:
                var dst = self.packets.create_sub_buffer[.uint8](0, n * _STRIDE)
                try:
                    gpu.decode_into[False](file, base, self.frames.data, dst)
                finally:
                    file.synchronize()
        log.decode_s += perf_counter() - start
        log.maximum = max(n, log.maximum)
        log.visits += n
        return n


struct Compactor(Movable):
    """Reusable per-batch scratch. Only block counts and clock ranks visit the CPU.
    """

    var ranks: _WordBuffer
    var sizes: _WordBuffer
    var indices: _WordBuffer
    var offsets: _WordBuffer
    var send: Buffer
    var link: Optional[Link]
    var host_sizes: List[UInt32]
    var host_starts: List[UInt32]
    var host_indices: List[UInt32]

    def __init__(out self, ctx: DeviceContext[], n: Int, dual: Bool) raises:
        var blocks = ceildiv(n, _WIDTH)
        self.ranks = ctx.enqueue_create_buffer[.uint32](n)
        self.sizes = ctx.enqueue_create_buffer[.uint32](blocks + n)
        self.indices = ctx.enqueue_create_buffer[.uint32](n)
        self.offsets = ctx.enqueue_create_buffer[.uint32](2 * blocks)
        self.link = None
        self.send = ctx.enqueue_create_buffer[.uint8](
            _STRIDE * (n if dual else 1)
        )
        self.host_sizes = List[UInt32](unsafe_uninit_length=blocks + n)
        self.host_starts = List[UInt32](unsafe_uninit_length=2 * blocks)
        self.host_indices = List[UInt32](unsafe_uninit_length=n)

    def distribute(
        mut self,
        gpu: GPU,
        mut log: Census,
        batch: Batch,
        n: Int,
        a: Int,
        b: Int,
        mut left: Owner,
        mut right: Owner,
    ) raises -> Bool:
        ref ctx = gpu.ctx
        var blocks = ceildiv(n, _WIDTH)
        var events = len(batch.ticks)
        if events > n:
            raise Error("Unexpected number of scans in batch")
        for t in range(events):
            var k = batch.ticks[t].index
            if k < 0 or k >= n:
                raise Error("Invalid local scan index")
            self.host_indices[t] = UInt32(k)
        try:
            ctx.enqueue_function[_classify](
                batch.packets,
                self.ranks,
                self.sizes,
                UInt32(n),
                UInt32(len(log.counts)),
                UInt32(a),
                UInt32(b),
                grid_dim=blocks,
                block_dim=_WIDTH,
            )
            if events:
                ctx.enqueue_copy(
                    self.indices.create_sub_buffer[.uint32](0, events),
                    self.host_indices.unsafe_ptr(),
                )
                ctx.enqueue_function[_events](
                    self.ranks,
                    self.indices,
                    self.sizes,
                    UInt32(blocks),
                    UInt32(events),
                    grid_dim=ceildiv(events, _WIDTH),
                    block_dim=_WIDTH,
                )
            ctx.enqueue_copy(
                self.host_sizes.unsafe_ptr(),
                self.sizes.create_sub_buffer[.uint32](0, blocks + events),
            )
        finally:
            ctx.synchronize()

        # Exclusive bases in capture order. Per-batch remote offsets start
        # at zero in scratch. The final destination starts at right.used.
        var end = left.used
        var send = 0
        for w in range(blocks):
            self.host_starts[2 * w] = UInt32(end)
            self.host_starts[2 * w + 1] = UInt32(send)
            end += Int(self.host_sizes[w] & _MASK)
            send += Int(self.host_sizes[w] >> _SHIFT)
        if end > left.capacity or send > right.capacity - right.used:
            return False
        for t in range(events):
            var w = batch.ticks[t].index // _WIDTH
            var packed = self.host_sizes[blocks + t]
            if left.capacity:
                var i = Int(self.host_starts[2 * w]) + Int(packed & _MASK)
                left.ticks.append(Tick(i, batch.ticks[t].ts))
            if right.capacity:
                var j = (
                    right.used
                    + Int(self.host_starts[2 * w + 1])
                    + Int((packed >> _SHIFT) & _MASK)
                )
                right.ticks.append(Tick(j, batch.ticks[t].ts))
        if end == left.used and not send:
            return True

        try:
            ctx.enqueue_copy(
                self.offsets.create_sub_buffer[.uint32](0, 2 * blocks),
                self.host_starts.unsafe_ptr(),
            )
            ctx.enqueue_function[_pack](
                batch.packets,
                self.ranks,
                self.offsets,
                left.data,
                self.send,
                UInt32(n),
                grid_dim=blocks,
                block_dim=_WIDTH,
            )
        finally:
            # Complete the source producer and release the borrowed bases.
            ctx.synchronize()
        if send:
            var size = send * _STRIDE
            var src = self.send.create_sub_buffer[.uint8](0, size)
            var dst = right.data.create_sub_buffer[.uint8](
                right.used * _STRIDE, size
            )
            var start = perf_counter()
            ref peer = gpu.partner.value()
            if not self.link:
                self.link = peer.channel()
            self.link.value().send(src, dst)
            log.stats.exchange(size, peer.peer, start)
        left.used = end
        right.used += send
        return True


def _flush(
    ctx: DeviceContext[], hist: _WordBuffer, mut log: Census, pitch: Int
) raises:
    var values = List[UInt32](unsafe_uninit_length=len(hist))
    try:
        ctx.enqueue_copy(values.unsafe_ptr(), hist)
    finally:
        ctx.synchronize()
    for b in range(len(log.counts)):
        var total = 0
        for i in range(pitch):
            total += Int(values[b * pitch + i])
        log.counts[b] += total


struct DeviceRouter(Distributor):
    """Classify on the first device. Transfer only the selected remote prefix.
    """

    comptime ON_HOST = False
    comptime RESERVED = 2 * _STRIDE + 96

    var capacity: Int
    var limit: Int
    var workers: Int
    var scan: Int64
    var wire: Bool

    def __init__(
        out self,
        batch: Int,
        workers: Int,
        scan: Int64,
        wire: Bool,
        budget: Int,
        limit: Int,
    ):
        # Leave at least three quarters of the flow budget for stored keys.
        self.capacity = min(batch, max(1, budget // (4 * Self.RESERVED)))
        self.limit = min(
            limit,
            max(
                0, (budget - self.capacity * Self.RESERVED - _STRIDE) // _STRIDE
            ),
        )
        self.workers = workers
        self.scan = scan
        self.wire = wire

    def scratch(self) -> Int:
        # Primary device only: two packets per frame, five words for
        # ranks and block/event metadata, plus room for framing scratch.
        # Flywheel transport allocations have their own budget.
        return self.capacity * Self.RESERVED

    def count(
        mut self,
        gpu: GPU,
        mut file: FileWindows,
        mut log: Census,
    ) raises:
        ref ctx = gpu.ctx
        var batch = Batch(ctx, file, self.capacity, self.wire)
        var size = len(log.counts)
        var pitch = 1
        while pitch < 2048 and pitch * size < self.capacity:
            pitch *= 2
        var rows = ctx.enqueue_create_buffer[.uint32](pitch * size)
        rows.enqueue_fill(0)
        var pending = 0
        var second = size // 2 if gpu.partner else size
        var compact = Compactor(ctx, self.capacity, Bool(gpu.partner))
        var first: Optional[Leading] = None
        while batch.reader.pos < file.size:
            var n = batch.read(gpu, file, log, self.scan, self.workers, True)
            if n:
                var start = perf_counter()
                # Flush on the total record count, even under complete skew.
                # All inter-window sums on the host are native-width.
                if pending + n > 1 << 30:
                    _flush(ctx, rows, log, pitch)
                    rows.enqueue_fill(0)
                    pending = 0
                ctx.enqueue_function[_histogram](
                    batch.packets,
                    rows,
                    UInt32(n),
                    UInt32(size),
                    UInt32(pitch - 1),
                    grid_dim=ceildiv(n, _WIDTH),
                    block_dim=_WIDTH,
                )
                pending += n
                # Speculate only on stripe zero. Cap the estimate by the
                # same memory and index limits as a normal pass. If the
                # sampled width or key mix changes, discard the prefix
                # and let the exact histogram size a normal replay.
                if log.records == 0 and self.limit > 0:
                    var width = max(1, batch.reader.pos // n)
                    var estimate = min(self.limit, file.size // width // size)
                    var cap = min(
                        self.limit, max(65536, estimate + estimate // 4)
                    )
                    var peer = (
                        gpu.partner.value().ctx.copy() if gpu.partner else ctx.copy()
                    )
                    first = Leading(
                        Owner(ctx, cap, 0, 0),
                        Owner(peer, cap if gpu.partner else 0, 0, 0),
                    )
                if first:
                    ref pair = first.value()
                    if not compact.distribute(
                        gpu, log, batch, n, 0, second, pair.left, pair.right
                    ):
                        first = None
                log.records += n
                log.events += len(batch.ticks)
                log.decode_s += perf_counter() - start
            if batch.reader.truncated:
                break
        _flush(ctx, rows, log, pitch)
        log.last = batch.reader.last
        log.truncated = batch.reader.truncated
        log.end = batch.reader.pos
        if first:
            ref pair = first.value()
            pair.left.seal(log.counts[0])
            pair.right.seal(log.counts[second] if gpu.partner else 0)
            if pair.left.used or pair.right.used:
                log.leading = first^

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
        var batch = Batch(gpu.ctx, file, self.capacity, self.wire)
        var compact = Compactor(gpu.ctx, self.capacity, Bool(gpu.partner))
        var seen = 0
        var events = 0
        while batch.reader.pos < file.size:
            var n = batch.read(gpu, file, log, self.scan, self.workers, False)
            seen += n
            events += len(batch.ticks)
            if events > log.events:
                raise Error("Capture changed between routing passes")
            if n:
                var start = perf_counter()
                if not compact.distribute(
                    gpu, log, batch, n, a, b, left, right
                ):
                    raise Error("Capture changed between routing passes")
                log.decode_s += perf_counter() - start
            if batch.reader.truncated:
                break
        log.verify(batch.reader, seen, events, left, right)
