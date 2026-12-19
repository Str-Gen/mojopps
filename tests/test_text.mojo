"""Check the exact bytes of UTC, dotted addresses and short CSV fields."""

from std.testing import assert_equal
from export import Row
from features import Flags, Stats
from packet import Address
from parquet import RowBuffer
from text import append_timestamp, address, flags


def check_bytes(data: List[UInt8], expected: StringSpan) raises:
    var raw = expected.as_bytes()
    assert_equal(len(data), len(raw))
    for i in range(len(data)):
        assert_equal(data[i], raw[i])


def check_time(t: Int64, expected: StringSpan) raises:
    # Force growth and an unaligned start. The earlier field must survive.
    var data = List[UInt8](capacity=1)
    data.append(44)
    append_timestamp(data, t)
    check_bytes(data, String(",", expected, " UTC"))


def check_fields(f: Flags, first: Bool) raises:
    var buf = RowBuffer(capacity=1)
    var expected = String()
    if not first:
        buf.data.append(65)
        expected.write("A,")
    var row = Row[False, origin_of(buf)](Pointer(to=buf), first)
    row.bits(f)
    for i in range(8):
        if i:
            expected.write(",")
        expected.write(f[i])
    var stats = Stats[1]()
    row.summary(stats)
    stats.add(11)
    row.summary(stats)
    expected.write(",0,0,0,0,0,11,11,0,11,11")
    check_bytes(buf.data, expected)


def main() raises:
    # Offset extreme dates by multiples of 400 Gregorian years to check
    # the month and day with a calendar that only supports years 1..9999.
    check_time(Int64.min, "-290308-12-21 19:59:05.224192")
    check_time(-62167219200000001, "-0001-12-31 23:59:59.999999")
    check_time(-62167219200000000, "0000-01-01 00:00:00")
    check_time(-62135596800000000, "0001-01-01 00:00:00")
    check_time(-1, "1969-12-31 23:59:59.999999")
    check_time(0, "1970-01-01 00:00:00")
    check_time(1, "1970-01-01 00:00:00.000001")
    check_time(1000, "1970-01-01 00:00:00.001")
    check_time(1234567000, "1970-01-01 00:20:34.567")
    check_time(951782400010000, "2000-02-29 00:00:00.010")
    check_time(4107542400123456, "2100-03-01 00:00:00.123456")
    check_time(253402300799999999, "9999-12-31 23:59:59.999999")
    check_time(253402300800000000, "+10000-01-01 00:00:00")
    check_time(Int64.max, "+294247-01-10 04:00:54.775807")

    var seed: UInt64 = 123
    for _ in range(10000):
        seed = seed * 6364136223846793005 + 1442695040888963407
        var x = UInt32(seed)
        var ip = Address(0, 0, 0, x)
        var plain = String(
            x >> 24, ".", (x >> 16) & 255, ".", (x >> 8) & 255, ".", x & 255
        )
        assert_equal(address(ip, 4), plain)
        ip[2] = 65535
        assert_equal(address(ip, 6), String("::ffff:", plain))
    assert_equal(address(Address(0, 0, 0, 0), 4), "0.0.0.0")
    assert_equal(
        address(Address(0, 0, 65535, UInt32.max), 6), "::ffff:255.255.255.255"
    )
    for mask in range(256):
        var expected = String()
        comptime for j in range(6):
            if mask & (1 << (5 - j)):
                expected.write("UAPRSF"[byte=j])
            else:
                expected.write(".")
        assert_equal(flags(UInt8(mask)), expected)
    for first in [False, True]:
        var small = Flags(1, 0, 2, 9, 8, 4, 2, 3)
        check_fields(small, first)
        for i in range(8):
            var values = small
            for n in [Int64(-1), 10, 65536, Int64.max]:
                values[i] = n
                check_fields(values, first)
    print("UTC, address, flag and CSV field checks passed")
