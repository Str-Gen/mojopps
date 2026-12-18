"""Device-resident capture pipeline, with bounded output and skew detection."""

from std.bit import next_power_of_two
from std.math import ceildiv
from std.sys import size_of
from max.algorithm import parallelize
from max.gpu import WARP_SIZE
from max.gpu.host import DeviceContext, DeviceBuffer
from capture import Tick
from session import Metrics, Policy
from features import Detailed
from group import assign, allocate_runs, scatter, restore_order
from history import Interval
from reduce import Result, reduce_flows
from export import Projection


def write_results[
    M: Metrics
](
    ctx: DeviceContext,
    src: DeviceBuffer[DType.uint8],
    n: Int,
    workers: Int,
    projection: Projection,
    mut file: FileHandle,
) raises:
    comptime stride = size_of[Result[M]]()
    var chunks = List[String](length=workers, fill=String())
    var ptr = chunks.unsafe_ptr()
    var width = min(n, workers * 512)
    # SAFETY: only plain numeric records can reach the kernel and no
    # element is read until its device-to-host copy has completed.
    var host = List[Result[M]](unsafe_uninit_length=width)
    for base in range(0, n, width):
        var count = min(n - base, width)
        var part = src.create_sub_buffer[DType.uint8](
            base * stride, count * stride
        )
        ctx.enqueue_copy(host.unsafe_ptr().unsafe_bitcast[UInt8](), part)
        ctx.synchronize()
        # SAFETY: results have no owning fields. Each thread formats a
        # disjoint initialized slice before the next host copy can start.
        var rows = host.unsafe_ptr()

        def format_part(w: Int) {imm}:
            var buf = String(capacity_bytes=(count // workers) * 512)
            for i in range(w * count // workers, (w + 1) * count // workers):
                ref r = rows.unsafe_offset(i)[]
                projection.emit(buf, r.flow, Int(r.cause))
            ptr.unsafe_offset(w)[] = buf^

        parallelize(format_part, workers, workers)
        for w in range(workers):
            file.write_all(ptr.unsafe_offset(w)[].as_bytes())


def aggregate[
    M: Metrics
](
    ctx: DeviceContext,
    packets: DeviceBuffer[DType.uint8],
    n: Int,
    ticks: List[Tick],
    last: Int64,
    policy: Policy,
    projection: Projection,
    workers: Int,
    mut file: FileHandle,
) raises -> Tuple[Int, Int]:
    comptime block = 4 * WARP_SIZE
    var grid = ceildiv(n, block)
    var size = Int(next_power_of_two(UInt32(n * 2)))
    var slots = ctx.enqueue_create_buffer[DType.uint32](size)
    var counts = ctx.enqueue_create_buffer[DType.uint32](size)
    var keys = ctx.enqueue_create_buffer[DType.uint32](n)
    var ranks = ctx.enqueue_create_buffer[DType.uint32](n)
    var starts = ctx.enqueue_create_buffer[DType.uint32](size)
    var groups = ctx.enqueue_create_buffer[DType.uint32](n)
    var order = ctx.enqueue_create_buffer[DType.uint32](n)
    var totals = ctx.enqueue_create_buffer[DType.uint32](3)
    slots.enqueue_fill(0)
    counts.enqueue_fill(0)
    totals.enqueue_fill(0)
    ctx.enqueue_function[assign](
        packets,
        slots,
        counts,
        keys,
        ranks,
        totals,
        UInt32(n),
        UInt32(size - 1),
        grid_dim=grid,
        block_dim=block,
    )
    ctx.enqueue_function[allocate_runs](
        keys,
        ranks,
        counts,
        starts,
        groups,
        totals,
        UInt32(n),
        grid_dim=grid,
        block_dim=block,
    )
    ctx.enqueue_function[scatter](
        keys, ranks, starts, order, UInt32(n), grid_dim=grid, block_dim=block
    )
    var meta = List[UInt32](length=3, fill=0)
    ctx.enqueue_copy(meta.unsafe_ptr(), totals)
    ctx.synchronize()
    var num = Int(meta[0])
    var distinct = Int(meta[1])
    if not num:
        return 0, 0
    if meta[2] or distinct > 524288:
        return -1, 0
    var runs = ceildiv(distinct, block)
    ctx.enqueue_function[restore_order](
        groups,
        counts,
        starts,
        order,
        UInt32(distinct),
        grid_dim=runs,
        block_dim=block,
    )
    comptime row = size_of[Result[M]]()
    var capacity = min(n * 2, min(524288, max(distinct * 2, 4096)))
    var (free, _) = ctx.get_memory_info()
    if (
        capacity * row
        + n * 2 * size_of[Interval]()
        + len(ticks) * size_of[Tick]()
        > Int(free) * 3 // 4
    ):
        return -1, 0
    var results = ctx.enqueue_create_buffer[DType.uint8](capacity * row)
    var rows = ctx.enqueue_create_buffer[DType.uint32](1)
    var scratch = ctx.enqueue_create_buffer[DType.uint8](
        2 * n * size_of[Interval]() if M == Detailed else size_of[Interval]()
    )
    var scans = ctx.enqueue_create_buffer[DType.uint8](
        len(ticks) * size_of[Tick]()
    )
    # SAFETY: same Tick layout on host and device, borrowed until sync.
    ctx.enqueue_copy(scans, ticks.unsafe_ptr().unsafe_bitcast[UInt8]())
    rows.enqueue_fill(0)
    comptime kernel = reduce_flows[M, row]
    ctx.enqueue_function[kernel](
        packets,
        order,
        groups,
        counts,
        starts,
        scans,
        scratch,
        results,
        rows,
        UInt32(distinct),
        UInt32(len(ticks)),
        last,
        policy.active,
        policy.idle,
        policy.early,
        UInt32(capacity),
        grid_dim=runs,
        block_dim=block,
    )
    var written: UInt32 = 0
    ctx.enqueue_copy(Pointer(to=written), rows)
    ctx.synchronize()
    if Int(written) > capacity:
        return -1, 0
    if not projection.discard:
        write_results[M](ctx, results, Int(written), workers, projection, file)
    return num, Int(written)
