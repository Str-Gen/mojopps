"""Compare the recovered right clock with independent input-order replay."""
from std.testing import assert_equal
from std.math import ceildiv
from std.sys import size_of
from ingest import Fragment, resolve_clocks, _CLOCK_RANGE
from packet import Packet
from capture import Tick
from max.gpu.host import DeviceContext


def check(ctx: DeviceContext[], n: Int, mode: Int, interval: Int64) raises:
    var r = Fragment(ctx, False)
    r.records = n
    r.packets = ctx.enqueue_create_buffer[.uint8](n * size_of[Packet]())
    var packets = List[Packet](capacity=n)
    for i in range(n):
        var t = Int64(i)
        if mode == 1:
            t = Int64(i // 32) * 97 - Int64((i % 32) * 71) - 290
        elif mode == 2:
            t = Int64(i * 33) if i < 5 * _CLOCK_RANGE or i > (n >> 1) else -1
        elif mode == 3:
            t = Int64(i) if i % _CLOCK_RANGE == 0 or i == n - 1 else -12345
        var packet = Packet(t)
        if i % 7:
            packet.kind = 17
        packets.append(packet)
    ctx.enqueue_copy(r.packets, packets.unsafe_ptr().unsafe_bitcast[UInt8]())
    ctx.synchronize()
    var scan = Int64(-11)
    var blocks = ceildiv(n, _CLOCK_RANGE)
    var minimum = blocks * size_of[Int64]()
    r.next_scan = 999
    assert_equal(resolve_clocks(ctx, r, scan, interval, minimum - 1), False)
    assert_equal(r.next_scan, 999)
    assert_equal(len(r.ticks), 0)
    for extra in [
        0,
        _CLOCK_RANGE * 8 - 1,
        _CLOCK_RANGE * 8,
        4 * _CLOCK_RANGE * 8 - 1,
        4 * _CLOCK_RANGE * 8,
        1 << 24,
    ]:
        r.ticks.clear()
        assert_equal(
            resolve_clocks(ctx, r, scan, interval, minimum + extra), True
        )
        var k = 0
        var limit = scan
        for i in range(n):
            if packets[i].ts >= limit:
                assert_equal(r.ticks[k].ts, packets[i].ts)
                assert_equal(r.ticks[k].index, i)
                limit = packets[i].ts + interval
                k += 1
        assert_equal(k, len(r.ticks))
        assert_equal(r.next_scan, limit)
    r.ticks.clear()
    assert_equal(resolve_clocks(ctx, r, Int64.max, interval, minimum), True)
    assert_equal(len(r.ticks), 0)
    assert_equal(r.next_scan, Int64.max)


def main() raises:
    var ctx = DeviceContext()
    var r = Fragment(ctx, False)
    assert_equal(resolve_clocks(ctx, r, 123, 1, 0), True)
    assert_equal(r.next_scan, 123)
    for n in [-1, 1 + len(r.packets) // size_of[Packet](), Int(Int32.max) + 1]:
        r.records = n
        assert_equal(resolve_clocks(ctx, r, 456, 1, 1 << 20), False)
        assert_equal(r.next_scan, 123)
    r.records = 0
    assert_equal(resolve_clocks(ctx, r, 456, 0, 1 << 20), False)
    r.ticks.append(Tick(0, 456))
    assert_equal(resolve_clocks(ctx, r, 456, 1, 1 << 20), False)
    assert_equal(len(r.ticks), 1)
    assert_equal(r.next_scan, 123)
    var cases = 0
    for n in [
        1,
        _CLOCK_RANGE - 1,
        _CLOCK_RANGE,
        2 * _CLOCK_RANGE + 1,
        19 * _CLOCK_RANGE + 3,
        271 * _CLOCK_RANGE - 1,
        (1 << 18) + 35,
    ]:
        for mode in range(4):
            for interval in [1, 100, 3001, 1 << 16]:
                check(ctx, n, mode, Int64(interval))
                cases += 1
    print(cases, "clock cases verified")
