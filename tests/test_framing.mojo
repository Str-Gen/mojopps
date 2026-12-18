"""Exercise multi-stripe device scans and the rejected-window write barrier."""

from std.testing import assert_equal
from std.sys import size_of
from max.gpu.host import DeviceContext
from framing import THREADS, SLOTS, rank_blocks, decode_segments
from packet import Packet


def check(
    ctx: DeviceContext[], n: Int, flag: Int, code: Int, short: Bool
) raises:
    var words = 4 * n + 2
    var host = ctx.enqueue_create_host_buffer[.uint32](words)
    var roots = ctx.enqueue_create_buffer[.uint32](words)
    var total = 0
    for i in range(n):
        var count = 1 + i % 53
        total += count
        host[i * 4] = UInt32(i * 19)
        host[i * 4 + 1] = UInt32(count)
        host[i * 4 + 2] = UInt32(i * 5)
        host[i * 4 + 3] = UInt32(code if i == flag else 0)
    host[4 * n] = UInt32.max
    host[4 * n + 1] = UInt32.max
    ctx.enqueue_copy(roots, host)
    var capacity = UInt32(total - Int(short))
    ctx.enqueue_function[rank_blocks](
        roots, UInt32(n), capacity, grid_dim=1, block_dim=THREADS
    )
    ctx.enqueue_copy(host, roots)
    ctx.synchronize()
    var prefix = 0
    for i in range(n):
        prefix += 1 + i % 53
        assert_equal(host[4 * i], UInt32(i * 19))
        assert_equal(host[4 * i + 1], UInt32(prefix))
        assert_equal(host[4 * i + 2], UInt32(i * 5))
        assert_equal(host[4 * i + 3], UInt32(code if i == flag else 0))
    assert_equal(host[4 * n + 1], UInt32(code))
    var reject = code == 2 or short
    assert_equal(host[4 * n], UInt32(0 if reject else total))
    if reject:
        # Even the sane first lane must not publish after a late failure.
        # All other segments have zero entries. Pass one valid empty frame,
        # whose decoded Packet would overwrite this sentinel.
        var segments = (n - 1) * THREADS + 1
        var meta = ctx.enqueue_create_buffer[.uint32](segments * 4)
        var offsets = ctx.enqueue_create_buffer[.uint32](segments * SLOTS)
        var raw = ctx.enqueue_create_buffer[.uint8](16)
        comptime stride = size_of[Packet]()
        var dst = ctx.enqueue_create_buffer[.uint8](stride)
        var result = ctx.enqueue_create_host_buffer[.uint8](stride)
        meta.enqueue_fill(0)
        meta.create_sub_buffer[.uint32](2, 1).enqueue_fill(1)
        offsets.enqueue_fill(0)
        raw.enqueue_fill(0)
        dst.enqueue_fill(173)
        ctx.enqueue_function[decode_segments](
            raw,
            offsets,
            meta,
            roots,
            dst,
            UInt32(segments),
            UInt32(64),
            UInt32(0),
            grid_dim=1,
            block_dim=THREADS,
        )
        ctx.enqueue_copy(result, dst)
        ctx.synchronize()
        for i in range(stride):
            assert_equal(result[i], UInt8(173))


def main() raises:
    var ctx = DeviceContext()
    for n in [1, THREADS - 1, THREADS, THREADS + 1, THREADS * 2 + 5]:
        check(ctx, n, 0, 0, False)
        check(ctx, n, n - 1, 1, False)
        check(ctx, n, n - 1, 2, False)
        check(ctx, n, n // 2, 2, False)
        check(ctx, n, 0, 1, True)
    print("25 block rank and rejection cases passed")
