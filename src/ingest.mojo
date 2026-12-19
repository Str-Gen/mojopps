"""Read and validate a contiguous range before publishing any flow."""

from std.math import ceildiv
from std.sys import size_of
from max.algorithm import parallelize
from max.gpu import WARP_SIZE, block_idx, thread_idx, global_idx
from max.gpu.primitives import block
from std.time import perf_counter
from max.gpu.host import DeviceContext
from backend import GPU, Staging, DecodePolicy
from capture import Frame, Reader, Tick, MAX_SNAP, plausible
from exchange import Buffer
from flywheel import FileWindows
from framing import IndexScratch, try_window
from packet import Packet
from profile import Stages
from group import Bytes


@fieldwise_init
struct ReadPlan(TrivialRegisterPassable):
    var limit: Int
    var budget: Int
    var batch: Int
    var workers: Int
    var scan: Int64
    var auto: Bool
    var use_wire: Bool
    var decoder: DecodePolicy


def _hint(records: Int, limit: Int, budget: Int) -> Int:
    """Allow a longer next tile while keeping both allocations in budget."""
    var spare = budget // size_of[Packet]() - limit
    return max(1, min(spare, min(limit, records + records // 8)))


def _reserve[
    T: Movable, F: def(Int) raises -> T
](hint: Int, create: F) raises -> T:
    """Retry a speculative allocation at the original one-record size."""
    if hint > 1:
        try:
            return create(hint)
        except err:
            try:
                return create(1)
            except:
                raise err^
    return create(1)


struct ReadCache(Movable):
    """Reusable I/O scratch for one descriptor and one device stream."""

    var hint: Int
    var workspace: Optional[IndexScratch]
    var storage: Optional[Staging[Frame]]

    def __init__(out self):
        self.hint = 1
        self.workspace = None
        self.storage = None


struct Fragment(Movable):
    """Own the initialized packet prefix and all local capture events."""

    var packets: Buffer
    var ticks: List[Tick]
    var end: Int
    var last: Int64
    var next_scan: Int64
    var truncated: Bool
    var repaired: Bool
    var discarded: Int
    var records: Int
    var largest_batch: Int
    var staged: Int
    var indexed: Int
    var read_time: Float64
    var decode_time: Float64
    var stages: Stages
    var cache: ReadCache

    def __init__(
        out self,
        ctx: DeviceContext[],
        profile: Bool,
        var cache: ReadCache = ReadCache(),
    ) raises:
        def create(n: Int) raises {imm} -> Buffer:
            return ctx.enqueue_create_buffer[.uint8](n * size_of[Packet]())

        self.packets = _reserve[Buffer](cache.hint, create)
        self.ticks = []
        self.end = 0
        self.last = 0
        self.next_scan = 0
        self.truncated = False
        self.repaired = False
        self.discarded = 0
        self.records = 0
        self.largest_batch = 0
        self.staged = 0
        self.indexed = 0
        self.read_time = 0
        self.decode_time = 0
        self.stages = Stages(profile)
        self.cache = cache^

    def release_cache(mut self, plan: ReadPlan) -> ReadCache:
        """Transfer fenced I/O scratch without releasing the packet store."""
        self.cache.hint = _hint(self.records, plan.limit, plan.budget)
        var storage = self.cache^
        self.cache = ReadCache()
        return storage^

    def recycle(deinit self, plan: ReadPlan) -> ReadCache:
        return self.release_cache(plan)

    def read(
        mut self,
        gpu: GPU,
        mut file: FileWindows,
        plan: ReadPlan,
        first: Int,
        stop: Int,
        next_scan: Int64 = Int64.max,
    ) raises -> Bool:
        """Read complete records whose headers start before the aligned stop."""
        comptime stride = size_of[Packet]()
        var reader = Reader(file, plan.use_wire, resumed=first != 0)
        var limit = plan.limit
        var budget = plan.budget
        if first or stop < file.size:
            if not reader.can_segment() or file.method == "mmap":
                return False
        if first:
            reader.pos = first
            # A resumed prefix has an exact threshold. The speculative
            # second range suppresses scans until both reads have joined.
            reader.next_scan = next_scan
        ref storage = self.cache.storage
        var staging = List[Packet]()
        ref workspace = self.cache.workspace
        var dense = len(self.packets) > stride
        while reader.pos < stop:
            var base = reader.pos
            var now = perf_counter()
            if dense:
                if self.stages.enabled:
                    file.select(base)
                    _ = self.stages.lap["read"](now)
                var upload = self.stages.now()
                file.prefetch(base)
                _ = self.stages.wait["prefetch"](gpu.ctx, upload)
                if reader.can_segment() and plan.scan:
                    var count = try_window(
                        gpu.ctx,
                        file,
                        reader,
                        self.packets,
                        min(limit, plan.batch),
                        self.records,
                        plan.scan,
                        self.ticks,
                        self.stages,
                        workspace,
                    )
                    if count:
                        self.indexed += count
                        self.records += count
                        self.largest_batch = max(self.largest_batch, count)
                        self.decode_time += perf_counter() - now
                        continue
            var host_start = self.stages.now()
            if not storage:
                storage = Staging[Frame](gpu.ctx, min(limit, plan.batch))
            ref frames = storage.value().data
            try:
                reader.fill(
                    file,
                    frames,
                    min(plan.batch, limit),
                    plan.scan,
                    plan.workers,
                )
            except:
                # Replay on the streaming path to export the valid prefix.
                return False
            _ = self.stages.lap["host_index"](host_start)
            self.read_time += perf_counter() - now
            if self.records + len(frames) > limit:
                return False
            if len(frames):
                for tick in reader.ticks:
                    self.ticks.append(Tick(tick.index + self.records, tick.ts))
                now = perf_counter()
                var needed = self.records + len(frames)
                if needed * stride > len(self.packets):
                    # Estimate from validated records, grow geometrically if
                    # later records are shorter. Never trust a sampled count.
                    var estimate = (stop - first) // max(
                        1, (reader.pos - first) // needed
                    )
                    # Avoid filling the device only to replay a clearly oversized
                    # file. The estimate affects scheduling, never record validity.
                    if estimate > limit + limit // 4:
                        if needed >= 65536 or reader.pos - first >= 8 << 20:
                            return False
                        estimate = min(estimate, 65536)
                    # Resize only if both allocations fit. A good first estimate
                    # no longer reserves a duplicate of the whole capture.
                    var room = min(
                        limit, (budget - len(self.packets)) // stride
                    )
                    if room < needed:
                        return False
                    var capacity = min(
                        room,
                        max(
                            needed,
                            max(
                                2 * len(self.packets) // stride,
                                estimate + estimate // 8,
                            ),
                        ),
                    )
                    var larger = gpu.ctx.enqueue_create_buffer[DType.uint8](
                        capacity * stride
                    )
                    if self.records:
                        var used = self.records * stride
                        gpu.ctx.enqueue_copy(
                            larger.create_sub_buffer[DType.uint8](0, used),
                            self.packets.create_sub_buffer[DType.uint8](
                                0, used
                            ),
                        )
                    self.packets = larger^
                var dst = self.packets.create_sub_buffer[DType.uint8](
                    self.records * size_of[Packet](),
                    len(frames) * size_of[Packet](),
                )
                # SAFETY: the window is validated and the copy finishes before refill.
                var host_count = gpu.stage(
                    file,
                    base,
                    frames,
                    dst,
                    staging,
                    plan.workers,
                    plan.decoder,
                )
                _ = self.stages.lap["stage"](now)
                dense = host_count == 0
                if (
                    not self.records
                    and host_count >= 1024
                    and plan.auto
                    and not first
                    and stop == file.size
                    and reader.pos < file.size
                ):
                    # The host can skip payload pages when gathering sparse
                    # headers. Reuse this descriptor and the current position.
                    file.use_mapping()
                self.staged += host_count
                self.records += len(frames)
                self.largest_batch = max(self.largest_batch, len(frames))
                self.decode_time += perf_counter() - now
            if reader.truncated:
                break
        self.end = reader.pos
        self.last = reader.last
        self.next_scan = reader.next_scan
        self.truncated = reader.truncated
        return True


comptime _CLOCK_WIDTH = 4 * WARP_SIZE


def _maxima(
    data: Bytes, maxima: MutPointer[Int64, MutUntrackedOrigin], n: UInt32
):
    """Include the timestamps of records whose packet decoder returned kind 0.
    """
    var i = global_idx.x
    var ts = Int64.min
    if i < Int(n):
        ts = data.unsafe_bitcast[Packet]().unsafe_offset(i)[].ts
    var latest = block.max[block_size=_CLOCK_WIDTH, broadcast=False](ts)
    if thread_idx.x == 0:
        maxima.unsafe_offset(block_idx.x)[] = latest


def resolve_clocks(
    ctx: DeviceContext[],
    mut chunk: Fragment,
    var threshold: Int64,
    interval: Int64,
    available: Int,
) raises -> Bool:
    """Recover the second range's scan clock after the first range joins."""
    var blocks = ceildiv(chunk.records, _CLOCK_WIDTH)
    if blocks * size_of[Int64]() > available:
        return False
    var maxima = ctx.enqueue_create_buffer[.int64](blocks)
    ctx.enqueue_function[_maxima](
        chunk.packets,
        maxima,
        UInt32(chunk.records),
        grid_dim=blocks,
        block_dim=_CLOCK_WIDTH,
    )
    var host = List[Int64](unsafe_uninit_length=blocks)
    ctx.enqueue_copy(host.unsafe_ptr(), maxima)
    ctx.synchronize()
    # Scan only blocks that can cross the current threshold. Revisit
    # their timestamps in capture order because they can go backwards.
    var batch = List[Packet](unsafe_uninit_length=_CLOCK_WIDTH)
    comptime stride = size_of[Packet]()
    debug_assert(not len(chunk.ticks))
    for i in range(blocks):
        if host[i] < threshold:
            continue
        var base = i * _CLOCK_WIDTH
        var count = min(_CLOCK_WIDTH, chunk.records - base)
        var part = chunk.packets.create_sub_buffer[.uint8](
            base * stride, count * stride
        )
        ctx.enqueue_copy(batch.unsafe_ptr().unsafe_bitcast[UInt8](), part)
        ctx.synchronize()
        for k in range(count):
            if batch[k].ts >= threshold:
                chunk.ticks.append(Tick(base + k, batch[k].ts))
                threshold = batch[k].ts + interval
    chunk.next_scan = threshold
    return True


def _candidate[records: Int](mut file: FileWindows, mark: Int) raises -> Int:
    file.select(mark)
    var data = file.view(mark)
    for i in range(min(len(data), MAX_SNAP + 16)):
        if plausible[records](data.unsafe_ptr(), i, len(data)):
            return mark + i
    return -1


def read_pair(
    gpu: GPU,
    plan: ReadPlan,
    mut first: FileWindows,
    mut second: FileWindows,
    mark: Int,
    mut left: Fragment,
    mut right: Fragment,
    begin: Int = 0,
    stop: Int = Int.max,
    next_scan: Int64 = Int64.max,
    repair: Bool = False,
) raises -> Bool:
    """Read two ranges on independent streams, without publishing any rows.

    The first range stops after the record spanning the window-aligned
    mark. A possible restart for the second must agree *exactly* with
    that position. When a table spans tiles the verified left prefix
    lets us recover the second range without rereading the whole file.
    """
    if first.size != second.size or not plan.scan or not mark:
        return False
    var start = _candidate[4](second, mark) if repair else _candidate[2](
        second, mark
    )
    if start < 0 and not repair:
        return False
    var a = Pointer(to=left)
    var b = Pointer(to=right)
    var input0 = Pointer(to=first)
    var input1 = Pointer(to=second)
    var other = GPU(gpu.partner.value().ctx)
    var flags = List[Int](length=2, fill=0)
    var done = flags.unsafe_ptr()
    var end = min(second.size, stop)

    def load(i: Int) {imm}:
        # SAFETY: each worker borrows its own descriptor and fragment.
        # Neither the pointers nor either context escape the join.
        try:
            if i:
                if start < 0:
                    return
                done.unsafe_offset(i)[] = Int(
                    b[].read(other, input1[], plan, start, end)
                )
            else:
                done[] = Int(
                    a[].read(gpu, input0[], plan, begin, mark, next_scan)
                )
        except:
            # A speculative failure is retried on the ordinary path.
            # That reader reports the original error and its valid prefix.
            pass

    parallelize(load, 2, 2)
    if (
        not flags[0]
        or left.truncated
        or left.end < mark
        or left.end >= end
        or not left.records
    ):
        return False
    if left.end != start:
        if not repair:
            return False
        # The candidate can lie *inside* a packet, even when several
        # plausible headers follow. Drop the whole speculative fragment.
        var discarded = right.records
        right = Fragment(other.ctx, right.stages.enabled)
        right.repaired = True
        right.discarded = discarded
        if not right.read(other, second, plan, left.end, end):
            return False
    elif not flags[1]:
        return False
    return not right.truncated and right.end >= end and right.records > 0
