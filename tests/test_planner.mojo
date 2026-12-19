"""Check index limits without allocating GiB of packet storage."""

from std.sys import size_of
from ingest import _hint, _reserve
from std.testing import assert_equal, assert_true
from device import _slots, MAX_OWNER, MAX_TABLE_KEYS, workspace
from features import Detailed
from packet import Packet


def check_start() raises:
    comptime stride = size_of[Packet]()
    assert_equal(_hint(0, 100, 300 * stride), 1)
    assert_equal(_hint(80, 100, 300 * stride), 90)
    assert_equal(_hint(100, 100, 300 * stride), 100)
    assert_equal(_hint(100, 100, 100 * stride), 1)
    assert_equal(_hint(80, 100, 105 * stride - 1), 4)
    assert_equal(_hint(1 << 28, 1 << 28, 1 << 40), 1 << 28)
    # Inject a refusal before a device allocation. A recovery gets the
    # minimal buffer. A second failure must preserve the initial error.
    for hint in [1, 200]:
        for room in [0, 1, 200]:
            var visits = 0
            var count = Pointer(to=visits)

            def create(n: Int) raises {imm} -> Int:
                count[] += 1
                if n > room:
                    raise Error("first" if count[] == 1 else "retry")
                return n

            var actual = 0
            try:
                actual = _reserve[Int](hint, create)
            except err:
                assert_equal(String(err), "first")
                assert_equal(room, 0)
            assert_equal(actual, min(hint, room))
            assert_equal(visits, 1 + Int(hint > 1 and hint > room))


def main() raises:
    check_start()
    # Routing selects high bits. A full endpoint check determines equality
    # and reversing a packet must always take exactly the same route.
    for start in [1024, 1300, 6400, 49152]:
        var second = 0
        for port in range(start, start + 256):
            var p = Packet()
            p.src[3] = 0x0A000001
            p.dst[3] = 0x08080808
            p.sport = 56789
            p.dport = UInt16(port)
            p.kind = 17
            var h = p.fingerprint()
            second += Int(h >> 31)
            swap(p.sport, p.dport)
            swap(p.src, p.dst)
            assert_equal(h, p.fingerprint())
        assert_true(96 <= second and second <= 160)

    comptime m = MAX_TABLE_KEYS
    assert_equal(_slots(m, 1), 1 << 31)
    assert_equal(_slots(m + 1, 1), 0)
    assert_equal(_slots(m + 1, 2), 1 << 31)
    assert_equal(_slots(2 * MAX_OWNER, 2), 0)
    assert_equal(_slots(2 * MAX_OWNER, 4), 1 << 31)
    # Large artificial budget isolates integer-width limits.
    comptime huge = 1 << 42
    for devices in [1, 2]:
        for n in [m - 1, m, m + 1, MAX_OWNER, MAX_OWNER + 1]:
            var (parts, _) = workspace[Detailed](
                n, n * devices, 3, devices, huge, huge, False
            )
            if n > MAX_OWNER:
                assert_equal(parts, 0)
            else:
                assert_equal(parts, devices * (1 if n <= m else 2))
                assert_true(_slots(n * devices, parts) <= 1 << 31)
        var (scans, _) = workspace[Detailed](
            1, 1, 1 << 32, devices, huge, huge, False
        )
        assert_equal(scans, 0)
        var (tight, _) = workspace[Detailed](
            m + 1, 1, 0, devices, 1 << 30, huge, True
        )
        assert_equal(tight, 0)
