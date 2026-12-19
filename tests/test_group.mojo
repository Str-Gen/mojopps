"""Check device ranks, complete key comparisons and ordered packet indices."""

from std.testing import assert_equal, assert_true
from std.math import ceildiv
from std.sys import size_of
from max.gpu import WARP_SIZE
from max.gpu.host import DeviceContext, DeviceBuffer
from device import Runs, BLOCK
from group import MAX_RUN, LONG_TAG, restore_order
from packet import Packet
from profile import Stages


def download[
    dtype: DType
](ctx: DeviceContext[], buf: DeviceBuffer[dtype], n: Int) raises -> List[
    Scalar[dtype]
]:
    var outbuf = List[Scalar[dtype]](length=n, fill=0)
    if n:
        try:
            ctx.enqueue_copy(
                outbuf.unsafe_ptr(), buf.create_sub_buffer[dtype](0, n)
            )
        finally:
            ctx.synchronize()
    return outbuf^


def record(id: Int, i: Int) -> Packet:
    # Permuting the address lanes preserves the fingerprint of each pair.
    var p = Packet(Int64(10000 - i))
    p.kind = 145
    p.src[id % 2] = UInt32(id // 2 + 1)
    p.dst[3] = 9
    p.sport = 567
    p.dport = 89
    if i % 3:
        swap(p.src, p.dst)
        swap(p.sport, p.dport)
    return p


def check(
    ctx: DeviceContext[],
    n: Int,
    keys: Int,
    part: Int,
    parts: Int,
    slots: Int = 512,
) raises:
    var stream = List[Packet](capacity=n)
    var selected = List[Bool](capacity=n)
    var expected = 0
    for i in range(n):
        var p = record(i % keys, i)
        if keys > 2 and i % 13 == 0:
            p.kind = 0
        var live = (
            p.kind != 0
            and Int((UInt64(p.fingerprint()) * UInt64(parts)) >> 32) == part
        )
        expected += Int(live)
        selected.append(live)
        stream.append(p)
    var data = ctx.enqueue_create_buffer[.uint8](n * size_of[Packet]())
    try:
        ctx.enqueue_copy(data, stream.unsafe_ptr().unsafe_bitcast[UInt8]())
    finally:
        ctx.synchronize()
        _ = stream^
    var stages = Stages()
    var grouped = Runs(ctx, data, n, part, parts, slots, stages)
    grouped.finish(ctx, stages)
    assert_equal(grouped.packets + grouped.spilled, expected)
    var mask = download(ctx, grouped.spill, n)
    var groups = download(ctx, grouped.groups, grouped.distinct)
    var order = download(ctx, grouped.order, grouped.packets)
    var counts = download(ctx, grouped.counts, slots)
    var present = List[Bool](length=n, fill=False)
    var starts = List[Int](length=keys, fill=-1)
    for k in range(grouped.distinct):
        var slot = Int(groups[k])
        assert_true(0 <= slot < slots)
        var span = grouped.starts.create_sub_buffer[.uint32](slot, 1)
        var base = Int(download(ctx, span, 1)[0])
        var stop = base + Int(counts[slot])
        assert_true(0 <= base < stop <= len(order))
        var previous = -1
        var key = Int(order[base]) % keys
        assert_equal(starts[key], -1)
        starts[key] = base
        for j in range(base, stop):
            var i = Int(order[j])
            assert_true(previous < i < n)
            assert_equal(i % keys, key)
            assert_true(selected[i] and not present[i])
            present[i] = True
            previous = i
    for i in range(n):
        if not selected[i]:
            assert_equal(mask[i], UInt8(0))
        elif n > MAX_RUN and keys == 1:
            assert_equal(mask[i], UInt8(LONG_TAG))
        elif slots == 1 and starts[i % keys] < 0:
            assert_equal(mask[i], UInt8(1))
        else:
            assert_true(present[i])
            assert_equal(mask[i], UInt8(2))
    if slots == 1:
        assert_equal(grouped.distinct, 1)
        assert_equal(grouped.spilled, n // 2)
    if keys == 1:
        assert_equal(grouped.long_keys, Int(n > MAX_RUN))


def restore(ctx: DeviceContext[]) raises:
    var groups = List[UInt32]()
    var starts = List[UInt32]()
    var counts = List[UInt32]()
    var indices = List[UInt32]()
    var seed = UInt32(764)
    for n in [1, 2, 31, 32, 33, 63, 100, 257, MAX_RUN]:
        for mode in range(6):
            groups.append(UInt32(len(groups)))
            var base = len(indices)
            starts.append(UInt32(base))
            counts.append(UInt32(n))
            for i in range(n):
                indices.append(UInt32(base + i))
            for i in range(n // 2):
                var a = base + i
                var b = base + n - i - 1
                if mode == 1 and not i or mode == 2:
                    indices.swap_elements(a, b)
                if mode == 3:
                    indices.swap_elements(base + 2 * i, base + 2 * i + 1)
                if mode == 4:
                    seed = seed * 1664525 + 1013904223
                    indices.swap_elements(a, base + Int(seed) % n)
                if mode == 5 and i % 8 == 0:
                    indices.swap_elements(a, a + 1)
            indices.append(UInt32.max)
    var ids = ctx.enqueue_create_buffer[.uint32](len(groups))
    var sizes = ctx.enqueue_create_buffer[.uint32](len(counts))
    var offsets = ctx.enqueue_create_buffer[.uint32](len(starts))
    var order = ctx.enqueue_create_buffer[.uint32](len(indices))
    try:
        ctx.enqueue_copy(ids, groups.unsafe_ptr())
        ctx.enqueue_copy(sizes, counts.unsafe_ptr())
        ctx.enqueue_copy(offsets, starts.unsafe_ptr())
        ctx.enqueue_copy(order, indices.unsafe_ptr())
        ctx.enqueue_function[restore_order](
            ids,
            sizes,
            offsets,
            order,
            UInt32(len(groups)),
            grid_dim=ceildiv(len(groups), BLOCK),
            block_dim=BLOCK,
        )
    finally:
        ctx.synchronize()
    var actual = download(ctx, order, len(indices))
    for i in range(len(actual)):
        assert_equal(
            actual[i], UInt32.max if indices[i] == UInt32.max else UInt32(i)
        )


def main() raises:
    var ctx = DeviceContext()
    assert_equal(record(0, 0).fingerprint(), record(1, 1).fingerprint())
    assert_true(not record(0, 0).matches(record(1, 1)))
    for n in [
        1,
        WARP_SIZE - 1,
        WARP_SIZE,
        WARP_SIZE + 1,
        BLOCK - 1,
        BLOCK,
        BLOCK + 1,
        MAX_RUN,
        MAX_RUN + 1,
    ]:
        check(ctx, n, 1, 0, 1)
        check(ctx, n, 2, 0, 1)
        check(ctx, n, 67, 0, 1)
    for part in range(3):
        check(ctx, 8197, 67, part, 3)
    check(ctx, 2 * BLOCK, 2, 0, 1, 1)
    restore(ctx)
    print("31 rank and spill cases and 54 order permutations passed")
