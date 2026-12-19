"""Device-resident capture pipeline, with bounded output and skew detection."""

from parquet import Output, RowBuffer
from std.bit import next_power_of_two
from std.math import ceildiv
from std.sys import size_of
from std.time import perf_counter
from max.algorithm import parallelize
from max.gpu import WARP_SIZE
from max.gpu.host import DeviceContext, DeviceBuffer
from capture import Tick, Frame
from session import Metrics, Policy
from backend import Staging, GPU
from exchange import Buffer
from profile import Stages
from partition import partition
from features import Detailed
from group import (
    sketch,
    REGISTERS,
    MAX_RANK,
    assign,
    allocate_runs,
    scatter,
    restore_order,
    gather,
    MAX_RUN,
    RUN_WORDS,
    LONG_TAG,
)
from table import Table
from packet import Packet
from history import Interval
from reduce import Result, reduce_flows
from export import Projection


def write_results[
    M: Metrics
](
    ctx: DeviceContext[],
    src: DeviceBuffer[DType.uint8],
    mut host: Staging[Result[M]],
    n: Int,
    workers: Int,
    projection: Projection,
    mut file: Output,
    mut stages: Stages,
) raises:
    comptime stride = size_of[Result[M]]()
    if n < 0 or n > len(src) // stride or not (1 <= workers <= 256):
        raise Error("Invalid result transfer dimensions")
    if not n:
        return
    var width = min(n, workers * 512)
    var chunks = List[RowBuffer](
        length=workers,
        fill_with=lambda i: RowBuffer(),
    )
    var ptr = chunks.unsafe_ptr()
    # SAFETY: results are plain numeric records. Retain two disjoint
    # halves and fence each copy before the host observes its bytes.
    var size = min(n, 2 * width)
    host.check_copy(ctx, size)
    if not (src.context_unknown() == ctx.copy().into_unknown_target()):
        raise Error("Result buffer belongs to a different stream")
    host.data.resize(unsafe_uninit_length=size)
    var storage = host.data.unsafe_ptr()

    def fetch(base: Int, slot: Int) raises {imm}:
        var count = min(n - base, width)
        var part = src.create_sub_buffer[DType.uint8](
            base * stride, count * stride
        )
        ctx.enqueue_copy(
            storage.unsafe_offset(slot).unsafe_bitcast[UInt8](), part
        )

    var slot = 0
    var pending = stages.now()
    try:
        fetch(0, slot)
        for base in range(0, n, width):
            var count = min(n - base, width)
            ctx.synchronize()
            var start = stages.lap["copy_results"](pending)
            var rows = storage.unsafe_offset(slot)
            if not stages.enabled and base + width < n:
                slot = width - slot
                fetch(base + width, slot)

            # SAFETY: every worker owns its buffer and a distinct slice of
            # the completed half until parallelize joins them.
            def format_part(w: Int) {imm}:
                # Keep the byte counters thread-local as they change per field.
                var buf = RowBuffer()
                swap(buf, ptr.unsafe_offset(w)[])
                buf.clear()
                for i in range(
                    w * count // workers, (w + 1) * count // workers
                ):
                    ref r = rows.unsafe_offset(i)[]
                    projection.emit(buf, r.flow, Int(r.cause))
                ptr.unsafe_offset(w)[] = buf^

            parallelize(format_part, workers, workers)
            start = stages.lap["format"](start)
            for w in range(workers):
                file.write(ptr.unsafe_offset(w)[])
            pending = stages.lap["write"](start)
            if stages.enabled and base + width < n:
                slot = width - slot
                fetch(base + width, slot)
    except e:
        # An output failure can interrupt the previous half while a
        # transfer into the next half is pending. Join before returning
        # ownership to a caller that can reuse either half immediately.
        try:
            ctx.synchronize()
        except:
            pass
        raise e^


comptime BLOCK = 4 * WARP_SIZE
comptime MAX_ROWS = 1 << 16
# One bit selects the owner and all ones marks a skipped packet. A full
# owner uses zero-based positions through 2**31 - 2. Hash slots need an
# independent limit because we target half-full power-of-two tables.
comptime MAX_OWNER = (1 << 31) - 1
comptime MAX_TABLE_KEYS = 1 << 30


def _slots(n: Int, partitions: Int) -> Int:
    var keys = ceildiv(n, partitions)
    if keys > MAX_TABLE_KEYS:
        return 0
    return Int(next_power_of_two(UInt32(max(1, keys) * 2)))


def size_hint(
    ctx: DeviceContext[], packets: Buffer, n: Int, available: Int
) raises -> Int:
    """Estimate a capacity hint using a conservative raw harmonic mean.

    The sketch deliberately omits small-range and bias corrections. It
    tends to overprovision. Underestimates can increase bounded-probe host
    spill but never affect key comparisons or per-packet scratch bounds.
    """
    if n < 4 * REGISTERS or available < REGISTERS * size_of[UInt32]():
        return n
    var registers = ctx.enqueue_create_buffer[.uint32](REGISTERS)
    registers.enqueue_fill(0)
    ctx.enqueue_function[sketch](
        packets,
        registers,
        UInt32(n),
        grid_dim=ceildiv(n, BLOCK),
        block_dim=BLOCK,
    )
    var host = List[UInt32](unsafe_uninit_length=REGISTERS)
    ctx.enqueue_copy(host.unsafe_ptr(), registers)
    ctx.synchronize()
    # Fixed-point arithmetic. The largest numerator is 2**49.
    var denominator = 0
    for rank in host:
        denominator += 1 << (MAX_RANK - Int(rank))
    return min(n, ceildiv((REGISTERS * REGISTERS) << MAX_RANK, denominator))


def per_record[M: Metrics]() -> Int:
    """Grouping indices, spill mask and worst-case interval history."""
    return (
        4 * size_of[UInt32]()
        + size_of[UInt8]()
        + (size_of[Interval]() if M == Detailed else 0)
    )


def workspace[
    M: Metrics
](
    n: Int,
    hint: Int,
    scans: Int,
    minimum: Int,
    available: Int,
    budget: Int,
    discard: Bool,
) -> Tuple[Int, Int]:
    """Choose disjoint hash passes and a safe result wave from actual layouts.
    """
    comptime row = size_of[Result[M]]()
    if n > MAX_OWNER or scans > Int(UInt32.max):
        return 0, 0
    # Four record-index arrays and one routing mask. Reserve for a skewed
    # distribution in which every record needs interval scratch in one pass.
    var fixed = n * per_record[M]()
    fixed += scans * size_of[Tick]()
    fixed += 0 if M == Detailed else size_of[Interval]()
    var required = 0 if discard else min(2 * MAX_RUN, 2 * n)
    var parts = minimum
    while parts <= 128:
        # Representatives, counts and starts. Limit the footprint of random
        # hash probes as well as respecting the total memory budget.
        var size = _slots(hint, parts)
        if not size:
            parts *= 2
            continue
        var table = (RUN_WORDS + 3 * size) * size_of[UInt32]()
        var left = available - fixed - table
        if left >= required * row and (table <= budget // 12 or parts == 128):
            return parts, MAX_ROWS if discard else min(MAX_ROWS, left // row)
        parts *= 2
    return 0, 0


@fieldwise_init
struct ReductionPlan(TrivialRegisterPassable):
    """Bounds and flow policy shared by all owners of one capture."""

    var records: Int
    var hint: Int
    var partitions: Int
    var max_rows: Int
    var last: Int64
    var policy: Policy
    var projection: Projection
    var workers: Int


@fieldwise_init
struct RecordSet[events: ImmOrigin](Movable):
    """A device allocation and the scan boundaries in its local index space."""

    var packets: Buffer
    var count: Int
    var ticks: ImmSpan[Tick, Self.events]


struct Runs(Movable):
    """The device owns one ordered index range per short key."""

    var totals: DeviceBuffer[DType.uint32]
    var counts: DeviceBuffer[DType.uint32]
    var starts: DeviceBuffer[DType.uint32]
    var groups: DeviceBuffer[DType.uint32]
    var order: DeviceBuffer[DType.uint32]
    var spill: DeviceBuffer[DType.uint8]
    var packets: Int
    var distinct: Int
    var spilled: Int
    var long_keys: Int

    def __init__(
        out self,
        ctx: DeviceContext[],
        packets: DeviceBuffer[DType.uint8],
        n: Int,
        part: Int,
        partitions: Int,
        slots_count: Int,
        mut stages: Stages,
    ) raises:
        var start = stages.now()
        var grid = ceildiv(n, BLOCK)
        var size = slots_count
        var slots = ctx.enqueue_create_buffer[DType.uint32](size)
        var keys = ctx.enqueue_create_buffer[DType.uint32](n)
        var ranks = ctx.enqueue_create_buffer[DType.uint32](n)
        self.totals = ctx.enqueue_create_buffer[DType.uint32](RUN_WORDS)
        self.counts = ctx.enqueue_create_buffer[DType.uint32](size)
        self.starts = ctx.enqueue_create_buffer[DType.uint32](size)
        self.groups = ctx.enqueue_create_buffer[DType.uint32](n)
        self.order = ctx.enqueue_create_buffer[DType.uint32](n)
        self.spill = ctx.enqueue_create_buffer[DType.uint8](n)
        slots.enqueue_fill(0)
        self.counts.enqueue_fill(0)
        self.totals.enqueue_fill(0)
        self.packets = 0
        self.distinct = 0
        self.spilled = 0
        self.long_keys = 0
        start = stages.wait["reserve"](ctx, start)
        if not n:
            # Empty persistent owners can still have pending expirations.
            return
        ctx.enqueue_function[assign](
            packets,
            slots,
            self.counts,
            keys,
            ranks,
            self.totals,
            UInt32(n),
            UInt32(size - 1),
            UInt32(part),
            UInt32(partitions),
            grid_dim=grid,
            block_dim=BLOCK,
        )
        start = stages.wait["assign"](ctx, start)
        ctx.enqueue_function[allocate_runs](
            keys,
            ranks,
            self.counts,
            self.starts,
            self.groups,
            self.totals,
            UInt32(n),
            grid_dim=grid,
            block_dim=BLOCK,
        )
        start = stages.wait["allocate_runs"](ctx, start)
        ctx.enqueue_function[scatter](
            keys,
            ranks,
            self.starts,
            self.order,
            self.spill,
            UInt32(n),
            grid_dim=grid,
            block_dim=BLOCK,
        )
        _ = stages.wait["scatter"](ctx, start)

    def finish(mut self, ctx: DeviceContext[], mut stages: Stages) raises:
        var start = stages.now()
        # Join only after every participating device has enqueued grouping.
        var meta = List[UInt32](length=RUN_WORDS, fill=0)
        try:
            ctx.enqueue_copy(meta.unsafe_ptr(), self.totals)
        finally:
            ctx.synchronize()
        start = stages.lap["counts"](start)
        self.packets = Int(meta[0])
        self.distinct = Int(meta[1])
        self.spilled = Int(meta[2])
        self.long_keys = Int(meta[3])
        if not self.distinct:
            return
        var grid = ceildiv(self.distinct, BLOCK)
        ctx.enqueue_function[restore_order](
            self.groups,
            self.counts,
            self.starts,
            self.order,
            UInt32(self.distinct),
            grid_dim=grid,
            block_dim=BLOCK,
        )

        _ = stages.wait["reorder"](ctx, start)

    def on_host[
        M: Metrics
    ](
        self,
        ctx: DeviceContext[],
        packets: DeviceBuffer[DType.uint8],
        ticks: ImmSpan[Tick, _],
        last: Int64,
        policy: Policy,
        projection: Projection,
        workers: Int,
        mut file: Output,
    ) raises -> Int:
        # Compact just the heavy keys, retaining scan events from *all*
        # frames, including invalid frames and keys that stayed on device.
        var mask = List[UInt8](unsafe_uninit_length=len(self.spill))
        ctx.enqueue_copy(mask.unsafe_ptr(), self.spill)
        ctx.synchronize()
        var table = Table[M](workers, policy, projection)
        var t = 0
        var i = 0
        var width = min(65536, self.spilled)
        var selected = List[UInt32](capacity=width)
        var subset = List[Packet](unsafe_uninit_length=width)
        var scans = List[Tick]()
        while i < len(mask):
            selected.clear()
            scans.clear()
            while i < len(mask) and len(selected) < width:
                while t < len(ticks) and ticks[t].index == i:
                    scans.append(Tick(len(selected), ticks[t].ts))
                    t += 1
                if (
                    mask[i] == 1
                    or mask[i] >= LONG_TAG
                    or (not self.packets and mask[i] == 2)
                ):
                    selected.append(UInt32(i))
                i += 1
            # Compaction can project multiple global events onto a single
            # local boundary, including the end of this owner's input.
            if i == len(mask):
                while t < len(ticks):
                    scans.append(Tick(len(selected), ticks[t].ts))
                    t += 1
            var count = len(selected)
            if count:
                var index = ctx.enqueue_create_buffer[DType.uint32](count)
                var dst = ctx.enqueue_create_buffer[DType.uint8](
                    count * size_of[Packet]()
                )
                ctx.enqueue_copy(index, selected.unsafe_ptr())
                ctx.enqueue_function[gather](
                    packets,
                    index,
                    dst,
                    UInt32(count),
                    grid_dim=ceildiv(count, BLOCK),
                    block_dim=BLOCK,
                )
                # SAFETY: count <= width and all copies finish before reuse.
                ctx.enqueue_copy(
                    subset.unsafe_ptr().unsafe_bitcast[UInt8](), dst
                )
                ctx.synchronize()
            table.batch(
                subset,
                count,
                scans,
                ImmSpan[Frame, ImmStaticOrigin](),
                ImmSpan[UInt8, ImmStaticOrigin](),
            )
            table.flush(file)
        var (_, rows) = table.close(last, file)
        return rows

    def finish_spill[
        M: Metrics
    ](
        self,
        ctx: DeviceContext[],
        data: RecordSet,
        plan: ReductionPlan,
        mut file: Output,
        mut stages: Stages,
    ) raises -> Int:
        var rows = 0
        if self.spilled:
            var start = stages.now()
            rows += self.on_host[M](
                ctx,
                data.packets,
                data.ticks,
                plan.last,
                plan.policy,
                plan.projection,
                plan.workers,
                file,
            )
            _ = stages.lap["spill"](start)
        return rows


@fieldwise_init
struct Waves[M: Metrics](Movable):
    """One bounded output arena and at most one pending wave per device.

    Only collect advances the committed offset. An overflowing group of
    flows can therefore be retried without repeating an earlier export.
    """

    var scratch: Buffer
    var scans: Buffer
    var rows: DeviceBuffer[.uint32]
    var results: Buffer
    var buffer: Staging[Result[Self.M]]
    var capacity: Int
    var width: Int
    var offset: Int
    var pending: Int

    def submit(
        mut self,
        ctx: DeviceContext[],
        runs: Runs,
        data: RecordSet,
        plan: ReductionPlan,
        mut stages: Stages,
    ) raises:
        debug_assert(self.pending == 0)
        if self.offset == runs.distinct:
            return
        var start = stages.now()
        self.pending = min(runs.distinct - self.offset, self.width)
        var part = runs.groups.create_sub_buffer[.uint32](
            self.offset, self.pending
        )
        self.rows.enqueue_fill(0)
        comptime kernel = reduce_flows[Self.M, size_of[Result[Self.M]]()]
        ctx.enqueue_function[kernel](
            data.packets,
            runs.order,
            part,
            runs.counts,
            runs.starts,
            self.scans,
            self.scratch,
            self.results,
            self.rows,
            UInt32(self.pending),
            UInt32(len(data.ticks)),
            plan.last,
            plan.policy.active,
            plan.policy.idle,
            plan.policy.early,
            UInt32(self.capacity),
            grid_dim=ceildiv(self.pending, BLOCK),
            block_dim=BLOCK,
        )
        _ = stages.wait["reduce"](ctx, start)

    def collect(
        mut self,
        ctx: DeviceContext[],
        plan: ReductionPlan,
        mut file: Output,
        mut stages: Stages,
    ) raises -> Int:
        debug_assert(self.pending > 0)
        var start = stages.now()
        var written: UInt32 = 0
        ctx.enqueue_copy(Pointer(to=written), self.rows)
        ctx.synchronize()
        _ = stages.lap["reduce"](start)
        var count = self.pending
        self.pending = 0
        if not plan.projection.discard:
            if Int(written) > self.capacity:
                # The preflight reserves enough rows for any one key.
                debug_assert(count > 1)
                self.width = max(
                    1, min(count // 2, count * self.capacity // Int(written))
                )
                return 0
            write_results[Self.M](
                ctx,
                self.results,
                self.buffer,
                Int(written),
                plan.workers,
                plan.projection,
                file,
                stages,
            )
        self.offset += count
        return Int(written)


def begin[
    M: Metrics
](
    ctx: DeviceContext[],
    mut runs: Runs,
    data: RecordSet,
    plan: ReductionPlan,
    mut stages: Stages,
) raises -> Optional[Waves[M]]:
    if not runs.packets:
        return None
    var initial = stages.now()
    comptime row = size_of[Result[M]]()
    var scratch_size = (runs.packets if M == Detailed else 1) * size_of[
        Interval
    ]()
    var scan_size = len(data.ticks) * size_of[Tick]()
    var (free, _) = ctx.get_memory_info()
    var budget = min(
        plan.max_rows, (Int(free) * 3 // 4 - scratch_size - scan_size) // row
    )
    # Each packet emits at most one snapshot or closure plus a possible
    # expired predecessor. Preflight *before* committing the first row.
    var discard = plan.projection.discard
    var minimum = 0 if discard else min(2 * MAX_RUN, 2 * runs.packets)
    if minimum > budget:
        runs.spilled += runs.packets
        runs.packets = 0
        return None
    var capacity = 0 if discard else min(
        budget, max(minimum, runs.distinct + runs.distinct // 8)
    )
    var waves = Waves[M](
        ctx.enqueue_create_buffer[.uint8](scratch_size),
        ctx.enqueue_create_buffer[.uint8](scan_size),
        ctx.enqueue_create_buffer[.uint32](1),
        ctx.enqueue_create_buffer[.uint8](max(1, capacity * row)),
        Staging[Result[M]](ctx, min(capacity, plan.workers * 1024)),
        capacity,
        MAX_ROWS if discard else capacity,
        0,
        0,
    )
    # Typed stores need not write padding. The DMA below copies complete
    # Result strides, so initialize the arena once, including padding.
    # Waves reuse these bytes and replace every logical output field.
    if capacity:
        waves.results.enqueue_fill(0)
    # SAFETY: the source belongs to the enclosing RecordSet. On errors
    # the staging guard drains the stream before its borrow can end.
    if scan_size:
        ctx.enqueue_copy(
            waves.scans, data.ticks.unsafe_ptr().unsafe_bitcast[UInt8]()
        )
    _ = stages.wait["prepare_reduce"](ctx, initial)
    waves.submit(ctx, runs, data, plan, stages)
    return waves^


def advance[
    M: Metrics, //
](
    mut work: Optional[Waves[M]],
    ctx: DeviceContext[],
    runs: Runs,
    data: RecordSet,
    plan: ReductionPlan,
    mut file: Output,
    mut stages: Stages,
) raises -> Int:
    ref wave = work.value()
    var rows = wave.collect(ctx, plan, file, stages)
    wave.submit(ctx, runs, data, plan, stages)
    if not wave.pending:
        work = None
    return rows


struct DeviceStats:
    var stages: Stages
    var secondary: Int
    var compacted: Int
    var peer_bytes: Int
    var staged_bytes: Int
    var exchange_time: Float64
    var group_time: Float64
    var publish_time: Float64

    def __init__(out self):
        self.stages = Stages()
        self.secondary = 0
        self.compacted = 0
        self.peer_bytes = 0
        self.staged_bytes = 0
        self.exchange_time = 0
        self.group_time = 0
        self.publish_time = 0

    def add(mut self, other: Self):
        self.stages.add(other.stages)
        self.secondary += other.secondary
        self.compacted += other.compacted
        self.peer_bytes += other.peer_bytes
        self.staged_bytes += other.staged_bytes
        self.exchange_time += other.exchange_time
        self.group_time += other.group_time
        self.publish_time += other.publish_time

    def exchange(mut self, size: Int, peer: Bool, start: Float64):
        self.exchange_time += perf_counter() - start
        if peer:
            self.peer_bytes += size
        else:
            self.staged_bytes += size


def consume[
    M: Metrics
](
    gpu: GPU,
    plan: ReductionPlan,
    local: RecordSet,
    remote: RecordSet,
    mut file: Output,
    mut stats: DeviceStats,
) raises -> Tuple[Int, Int, Int]:
    var rows = 0
    var decoded = 0
    var reduced = 0
    var devices = 2 if gpu.partner else 1
    debug_assert(plan.partitions % devices == 0)
    var passes = plan.partitions // devices
    var size = _slots(plan.hint, plan.partitions)
    debug_assert(size > 0)
    for part in range(passes):
        var start = perf_counter()
        var first = Runs(
            gpu.ctx,
            local.packets,
            local.count,
            part,
            plan.partitions,
            size,
            stats.stages,
        )
        var second: Optional[Runs] = None
        if gpu.partner:
            second = Runs(
                gpu.partner.value().ctx,
                remote.packets,
                remote.count,
                part + passes,
                plan.partitions,
                size,
                stats.stages,
            )
        first.finish(gpu.ctx, stats.stages)
        if second:
            second.value().finish(gpu.partner.value().ctx, stats.stages)
        stats.group_time += perf_counter() - start
        # The writer has a single owner, including its partially filled
        # Parquet row group. Each partition publishes exactly once.
        start = perf_counter()
        # Submit both first waves before waiting for a row count. While
        # one arena is copied and formatted its peer can keep reducing.
        var left = begin[M](gpu.ctx, first, local, plan, stats.stages)
        var right: Optional[Waves[M]] = None
        if second:
            right = begin[M](
                gpu.partner.value().ctx,
                second.value(),
                remote,
                plan,
                stats.stages,
            )
        while Bool(left) or Bool(right):
            if left:
                rows += advance(
                    left, gpu.ctx, first, local, plan, file, stats.stages
                )
            if right:
                rows += advance(
                    right,
                    gpu.partner.value().ctx,
                    second.value(),
                    remote,
                    plan,
                    file,
                    stats.stages,
                )
        rows += first.finish_spill[M](gpu.ctx, local, plan, file, stats.stages)
        decoded += first.packets + first.spilled
        reduced += first.packets
        if second:
            ref runs = second.value()
            rows += runs.finish_spill[M](
                gpu.partner.value().ctx, remote, plan, file, stats.stages
            )
            decoded += runs.packets + runs.spilled
            reduced += runs.packets
            stats.secondary += runs.packets
        stats.publish_time += perf_counter() - start
    return decoded, rows, reduced


def aggregate[
    M: Metrics
](
    gpu: GPU,
    plan: ReductionPlan,
    packets: Buffer,
    ticks: List[Tick],
    mut file: Output,
    mut stats: DeviceStats,
    compact: Bool,
    available: Int,
) raises -> Tuple[Int, Int, Int]:
    var n = plan.records
    var all = RecordSet(packets.copy(), n, Span(ticks))
    if not gpu.partner:
        return consume[M](gpu, plan, all, all, file, stats)
    ref other = gpu.partner.value()
    var start = perf_counter()
    if compact:
        var split = partition(gpu.ctx, other, packets, n, ticks, available)
        if split:
            ref owners = split.value()
            var size = len(owners.other)
            var remote = size // size_of[Packet]()
            stats.compacted += n
            stats.exchange(size, other.peer, start)
            var a = RecordSet(
                packets.copy(), n - remote, Span(owners.first_ticks)
            )
            var b = RecordSet(
                owners.other.copy(), remote, Span(owners.second_ticks)
            )
            return consume[M](gpu, plan, a, b, file, stats)
    # Mirror only initialized records. Both immutable stores retain absolute
    # ordinals, including invalid frames that trigger capture-wide scans.
    var size = n * size_of[Packet]()
    var replica = other.ctx.enqueue_create_buffer[.uint8](size)
    var link = other.channel()
    link.send(packets.create_sub_buffer[.uint8](0, size), replica)
    stats.exchange(size, other.peer, start)
    var b = RecordSet(replica^, n, Span(ticks))
    return consume[M](gpu, plan, all, b, file, stats)
