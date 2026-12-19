"""Compare complete ordered and split updates, including typed numeric bits."""

from std.testing import assert_equal, assert_true, assert_false
from capture import Tick
from continuation import LONG
from export import Projection
from features import Detailed
from history import Interval
from long_runs import _unbroken
from packet import Packet, SYN, ACK, RST, FIN
from parquet import RowBuffer
from reduce import Cursor
from schema import CIC, RUSTIFLOW
from session import Policy, SHUTDOWN


def compare_rows(left: Cursor[Detailed], right: Cursor[Detailed]) raises:
    for schema in [RUSTIFLOW, CIC]:
        for binary in [False, True]:
            for clean in [False, True]:
                var projection = Projection(schema, clean, False, binary)
                var a = RowBuffer()
                var b = RowBuffer()
                var f = left.flow.copy()
                var g = right.flow.copy()
                projection.emit(a, f, SHUTDOWN)
                projection.emit(b, g, SHUTDOWN)
                assert_true(a.data == b.data)
                assert_true(a.numbers == b.numbers)
    ref a = left.flow.session
    ref b = right.flow.session
    assert_equal(a.first, b.first)
    assert_equal(a.last, b.last)
    assert_equal(a.next_export, b.next_export)
    assert_equal(a.expected, b.expected)
    assert_equal(a.response, b.response)
    assert_equal(a.handshake, b.handshake)
    assert_equal(a.syn, b.syn)
    assert_equal(a.initial_response, b.initial_response)
    assert_equal(left.previous, right.previous)
    assert_equal(left.opened, right.opened)
    for d in range(2):
        assert_equal(left.sizes[d], right.sizes[d])
        assert_equal(left.heads[d], right.heads[d])
        assert_equal(a.peers[d].highest, b.peers[d].highest)
        assert_equal(a.peers[d].fin_end, b.peers[d].fin_end)
        assert_equal(a.peers[d].fin_ack, b.peers[d].fin_ack)


def check(proto: Int, same: Bool) raises:
    var policy = Policy(3601_000_000, 121_000_000, 0)
    var p = Packet()
    p.kind = UInt8(proto)
    p.sport = 319
    p.dport = UInt16(319 if same else 443)
    p.src[0] = 9
    p.dst[0] = UInt32(9 if same else 1)
    var serial = Cursor[Detailed](p, policy)
    var split = serial.copy()
    var a = List[Interval](length=2 * LONG, fill=Interval(-1, -1))
    var b = a.copy()
    var private_a = a.unsafe_ptr().unsafe_origin_cast[MutUntrackedOrigin]()
    var private_b = b.unsafe_ptr().unsafe_origin_cast[MutUntrackedOrigin]()
    var slab = List[Packet](capacity=262144)
    var ticks = List[Tick]()
    var saved = UInt32(0)
    var count = Pointer(to=saved).unsafe_origin_cast[MutUntrackedOrigin]()
    var scratch = UInt8(0)
    var dst = Pointer(to=scratch).unsafe_origin_cast[MutUntrackedOrigin]()
    var random = UInt32(41533)
    var offset = 0
    var seq = SIMD[DType.uint32, 2](0xFFFFF000)
    var base = Int64(0)
    # Part of the capture moves backward. Later visits bridge gaps,
    # repeat a packet, grow new intervals and cross active periods.
    for n in [1, 8191, 8192, 65536, 262144, 11, 16403]:
        slab.clear()
        for i in range(n):
            var j = offset + i
            random = (random ^ (random >> 15)) * 0x7FEB352D
            if j and j % 27011 == 0:
                base += 6_000_001
            p.ts = base + Int64(j * 13 + Int(random % 271))
            if not same and random % 7 == 1:
                swap(p.src, p.dst)
                swap(p.sport, p.dport)
            var d = Int(p.sport == 319)
            p.flags = UInt8(SYN | ACK if not j else ACK)
            p.window = UInt16(random >> 9) if i % 23 else 0
            p.header = UInt8(20 + (random % 4) * 4)
            p.detail = UInt16(random)
            p.ack = UInt32(i // 17)
            p.payload = UInt16(random % 23) if i % 7 else 0
            p.length = UInt16(p.header) + p.payload
            if i % 13:
                seq[d] += 41
            p.seq = seq[d] - UInt32(13 if i % 29 == 0 else 0)
            slab.append(p)
        ticks.append(Tick(offset, slab[0].ts))
        # Capacity zero deliberately disables writes. No accepted step
        # can close a session or emit an early export.
        for i in range(n):
            serial.step(
                slab[i],
                offset + i,
                policy,
                ticks.unsafe_ptr(),
                len(ticks),
                private_a,
                2 * LONG,
                dst,
                count,
                0,
            )
        offset += n
        assert_equal(saved, UInt32(0))
        assert_true(
            _unbroken(
                split, Span(slab), offset - 1, policy, Span(ticks), private_b
            )
        )
        compare_rows(serial, split)
        for i in range(2 * LONG):
            assert_equal(a[i].start, b[i].start)
            assert_equal(a[i].end, b[i].end)
    var old = split.copy()
    var row = b.copy()
    for d in range(2):
        split.flow.session.peers[d].fin_end = 0
        assert_false(
            _unbroken(split, Span(slab), offset, policy, Span(ticks), private_b)
        )
        split.flow.session.peers[d].fin_end = -1
    for flag in [FIN, RST]:
        slab[4].flags = UInt8(flag)
        assert_false(
            _unbroken(split, Span(slab), offset, policy, Span(ticks), private_b)
        )
        slab[4].flags = UInt8(ACK)
    for opts in [
        Policy(10, 100, 0),
        Policy(10000000000, 0, 0),
        Policy(policy.active, policy.idle, 1),
    ]:
        assert_false(
            _unbroken(split, Span(slab), offset, opts, Span(ticks), private_b)
        )
    ticks.append(Tick(offset, split.flow.session.last + policy.idle))
    assert_false(
        _unbroken(split, Span(slab), offset, policy, Span(ticks), private_b)
    )
    compare_rows(old, split)
    for i in range(2 * LONG):
        assert_equal(row[i].start, b[i].start)
        assert_equal(row[i].end, b[i].end)


def main() raises:
    for proto in [6, 134, 17, 1, 186]:
        check(proto, False)
        check(proto, True)
    print("Ordered split updates agree through 70 batches in 10 streams")
