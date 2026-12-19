"""Exercise multi-stripe device scans and the rejected-window write barrier."""

from std.testing import assert_equal
from std.sys import size_of
from std.math import ceildiv
from capture import plausible, MAX_SNAP
from group import Bytes, Output
from max.gpu import global_idx, thread_idx, WARP_SIZE
from max.gpu.host import DeviceContext
from framing import (
    seek,
    THREADS,
    SLOTS,
    rank_blocks,
    decode_segments,
)
from packet import Packet


# Small fixed regions exercise every candidate alignment, clipped scan
# interval and short header. CPU plausible() is the unfiltered reference.
comptime BYTES = 128
comptime REGIONS = 64
comptime STARTS = 16


def _search(data: Bytes, hits: Output, count: UInt32):
    var i = global_idx.x
    if i < Int(count):
        var first = i % STARTS
        var size = i // STARTS % BYTES
        var region = i // (STARTS * BYTES)
        var stop = max(first, size - (region % 19))
        hits.unsafe_offset(i)[] = UInt32(
            seek(data.unsafe_offset(region * BYTES), first, stop, size)
        )


def _cooperative(data: Bytes, hits: Output, groups: UInt32):
    var i = global_idx.x // WARP_SIZE
    if i < Int(groups):
        var region = i % 16
        var window = i // 16 % 5
        var start = (i // 80) % 17
        var length = Int(6144) - region % 8 - ((i // 80 // 17) % 65)
        var stop = min(length, start + [1, 127, 263, 2051, 5889][window])
        var found = seek[True](
            data.unsafe_offset(region * 6144 + region % 8), start, stop, length
        )
        if thread_idx.x % WARP_SIZE == 0:
            hits.unsafe_offset(i)[] = UInt32(found)


def check_group(ctx: DeviceContext[]) raises:
    comptime span = 6144
    comptime groups = 16 * 5 * 17 * 65
    var source = ctx.enqueue_create_host_buffer[.uint8](16 * span)
    var hits = ctx.enqueue_create_host_buffer[.uint32](groups)
    var data = ctx.enqueue_create_buffer[.uint8](16 * span)
    var found = ctx.enqueue_create_buffer[.uint32](groups)
    var bits: UInt32 = 30891
    for i in range(len(source)):
        bits = bits * 1664525 + 1013904223
        source[i] = UInt8(
            0 if i < span else 165 if i < 2 * span else bits >> 24
        )
    # Cover ties and late hits in separate rounds rather than overlapping
    # the headers. Every possible candidate is checked independently below.
    for i in range(2, 16):
        var p = source.unsafe_ptr().unsafe_offset(i * span)
        var x = [
            15,
            16,
            19,
            21,
            30,
            127,
            128,
            255,
            262,
            1028,
            2048,
            4095,
            5120,
            5844,
        ][i - 2]
        for j in range(4):
            var words = SIMD[DType.uint32, 4](33, 999999, 48, 412)
            p.unsafe_offset(x + 64 * j).unsafe_bitcast[UInt32]().unsafe_store[
                width=4, alignment=1
            ](words)
    try:
        ctx.enqueue_copy(data, source)
        ctx.enqueue_function[_cooperative](
            data,
            found,
            UInt32(groups),
            grid_dim=ceildiv(groups * WARP_SIZE, THREADS),
            block_dim=THREADS,
        )
        ctx.enqueue_copy(hits, found)
    finally:
        ctx.synchronize()
    for i in range(groups):
        var region = i % 16
        var window = i // 16 % 5
        var start = (i // 80) % 17
        var length = span - region % 8 - ((i // 80 // 17) % 65)
        var stop = min(length, start + [1, 127, 263, 2051, 5889][window])
        var p = source.unsafe_ptr().unsafe_offset(region * span + region % 8)
        while start < stop and not plausible(p, start, length):
            start += 1
        assert_equal(hits[i], UInt32(start))
    print(groups, "cooperative searches passed")


def check_search(ctx: DeviceContext[]) raises:
    comptime n = REGIONS * STARTS * BYTES
    var raw = ctx.enqueue_create_host_buffer[.uint8](BYTES * REGIONS)
    var results = ctx.enqueue_create_host_buffer[.uint32](n)
    var input = ctx.enqueue_create_buffer[.uint8](len(raw))
    var hits = ctx.enqueue_create_buffer[.uint32](n)
    var bits: UInt32 = 1701
    for i in range(len(raw)):
        bits = bits * 1664525 + 1013904223
        var fill = UInt8(bits >> 24)
        if i // BYTES % 4 == 0:
            fill = 0
        elif i // BYTES % 4 == 1:
            fill = 1
        raw[i] = fill
    for k in range(3, REGIONS):
        # The real headers can be near plausible impostors, at an
        # unaligned address or partly outside this query's view.
        for j in range(2):
            var start = k * BYTES + 16 + k % 16 + 23 * j
            var values = SIMD[DType.uint32, 4](123, 999999, 7, MAX_SNAP)
            if not j and k >= 32:
                if k % 3 == 0:
                    values[1] = 1000000
                elif k % 3 == 1:
                    values[2] = 0
                else:
                    values[3] = MAX_SNAP + 1
            raw.unsafe_ptr().unsafe_offset(start).unsafe_bitcast[
                UInt32
            ]().unsafe_store[width=4, alignment=1](values)
    try:
        ctx.enqueue_copy(input, raw)
        ctx.enqueue_function[_search](
            input,
            hits,
            UInt32(n),
            grid_dim=ceildiv(n, THREADS),
            block_dim=THREADS,
        )
        ctx.enqueue_copy(results, hits)
    finally:
        ctx.synchronize()
    for i in range(n):
        var expected = i % STARTS
        var size = i // STARTS % BYTES
        var region = i // (STARTS * BYTES)
        var stop = max(expected, size - (region % 19))
        var bytes = raw.unsafe_ptr().unsafe_offset(region * BYTES)
        while expected < stop and not plausible(bytes, expected, size):
            expected += 1
        assert_equal(results[i], UInt32(expected))
    print(n, "GPU candidate searches matched scalar scanning")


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
    check_search(ctx)
    check_group(ctx)
    for n in [1, THREADS - 1, THREADS, THREADS + 1, THREADS * 2 + 5]:
        check(ctx, n, 0, 0, False)
        check(ctx, n, n - 1, 1, False)
        check(ctx, n, n - 1, 2, False)
        check(ctx, n, n // 2, 2, False)
        check(ctx, n, 0, 1, True)
    print("25 block rank and rejection cases passed")
