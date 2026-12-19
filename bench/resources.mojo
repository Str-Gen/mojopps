"""Query compiled resource limits without launching the packet kernels."""

from std.sys import size_of
from max.gpu.host import DeviceContext, DeviceAttribute, Attribute
from max.gpu import WARP_SIZE
from max._driver.max_license.device_context_dispatch.device_context import (
    use_legacy_backend,
)
from group import assign, allocate_runs, scatter, restore_order, gather
from partition import _count, _prefix, _scatter, _WIDTH
from continuation import (
    Saved,
    continue_runs,
    close_tile,
    side_runs,
    CLOSE_LANES,
)
from reduce import Result
from device import BLOCK
from features import Detailed
from framing import (
    THREADS,
    inspect_segments,
    join_segments,
    rank_blocks,
    decode_segments,
)


def report[
    types: TypeList[Trait=AnyType, ...],
    //,
    kernel: def(*args: *types) thin -> None,
](ctx: DeviceContext[], name: StaticString, width: Int) raises:
    var f = ctx.compile_function[kernel]()
    var blocks = f.occupancy_max_active_blocks_per_multiprocessor(width, 0)
    var regs = -1
    var local = -1
    var shared = -1
    comptime if use_legacy_backend():
        regs = f.get_attribute(Attribute.NUM_REGS)
        local = f.get_attribute(Attribute.LOCAL_SIZE_BYTES)
        shared = f.get_attribute(Attribute.SHARED_SIZE_BYTES)
    if blocks <= 0 or width % WARP_SIZE:
        raise Error("Invalid block size")
    print(
        "kernel",
        name,
        "threads",
        width,
        "registers",
        regs,
        "local",
        local,
        "shared",
        shared,
        "blocks",
        blocks,
        "warps",
        blocks * width // WARP_SIZE,
    )


def main() raises:
    var ctx = DeviceContext(0)
    var threads = ctx.device().get_attribute(
        DeviceAttribute.MAX_THREADS_PER_MULTIPROCESSOR
    )
    comptime stride = size_of[Saved[Detailed]]()
    print(
        "warp",
        WARP_SIZE,
        "threads_per_sm",
        threads,
        "saved",
        stride,
        "result",
        size_of[Result[Detailed]](),
    )
    report[inspect_segments[False]](ctx, "inspect", THREADS)
    report[inspect_segments[True]](ctx, "repair", THREADS)
    report[join_segments](ctx, "join", THREADS)
    report[rank_blocks](ctx, "rank", THREADS)
    report[decode_segments](ctx, "decode", THREADS)
    report[_count](ctx, "owners", _WIDTH)
    report[_prefix](ctx, "prefix", _WIDTH)
    report[_scatter](ctx, "split", _WIDTH)
    report[assign](ctx, "assign", BLOCK)
    report[allocate_runs](ctx, "allocate", BLOCK)
    report[scatter](ctx, "scatter", BLOCK)
    report[restore_order](ctx, "order", BLOCK)
    report[gather](ctx, "gather", BLOCK)
    report[continue_runs[Detailed, stride]](ctx, "continue", BLOCK)
    report[continue_runs[Detailed, stride, True]](ctx, "core", BLOCK)
    report[side_runs](ctx, "sides", BLOCK)
    report[close_tile[Detailed, stride, CLOSE_LANES]](
        ctx, "cooperative_close", BLOCK
    )
    report[close_tile[Detailed, stride]](ctx, "scalar_close", BLOCK)
