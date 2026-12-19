"""Compare rotating interval storage to sorted dynamic ranges after each edit."""
from std.testing import assert_equal, assert_true
from history import Interval, History, Scratch, MAX_INTERVALS
from packet import Packet, SYN, FIN


def check(direction: Int) raises:
    var memory = List[Interval](
        length=MAX_INTERVALS + 2, fill=Interval(-99, -99)
    )
    # SAFETY: the two guard slots surround a 1024-element range. The
    # list stays alive and stationary for the lifetime of the scratch.
    var start = 1 if direction == 1 else MAX_INTERVALS
    var ranges = Scratch(
        memory.unsafe_ptr()
        .unsafe_offset(start)
        .unsafe_origin_cast[MutUntrackedOrigin](),
        direction,
        0,
        0,
    )
    var reference = History()
    var pkt = Packet()
    var random = UInt32(1234)
    var rotated = False
    var shrunk = False
    var top = UInt32(0xFFFFF000)
    for i in range(9199):
        random = (random ^ (random >> 15)) * 0x7FEB352D
        var seq = top
        pkt.flags = 0
        pkt.payload = 3
        if i % 4096 < 2200:
            top += 11
        elif i % 4096 < 4095:
            # Merge, repeat, insert before the oldest retained range,
            # or create a gap at the highest sequence number.
            seq -= random % 17000
            pkt.payload = UInt16((random >> 18) % 40)
            if i % 7 == 0:
                pkt.payload = 0
                pkt.flags = UInt8(SYN if i % 3 else FIN)
            if i % 5 == 0:
                top += 101
        else:
            seq = top - 40000
            pkt.payload = 50000
            top += 15000
        pkt.seq = seq
        var expected = reference.observe(pkt)
        var actual = ranges.observe(pkt)
        assert_equal(actual, expected)
        assert_equal(ranges.count(), reference.count())
        rotated |= ranges.head != 0
        shrunk |= ranges.head != 0 and ranges.count() < MAX_INTERVALS
        for j in range(reference.count()):
            var a = ranges.at(j)
            var b = reference.at(j)
            assert_equal(a.start, b.start)
            assert_equal(a.end, b.end)
        assert_equal(memory[0].start, -99)
        assert_equal(memory[MAX_INTERVALS + 1].end, -99)
    assert_true(rotated and shrunk)


def main() raises:
    check(1)
    check(-1)
    print("Both directions agree after 18,398 interval updates")
