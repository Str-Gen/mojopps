"""RustiFlow's address, time and category spellings, in UTC."""

from packet import Address
from decimal_bytes import pair, large_integer

comptime CAUSES = [
    StaticString("None"),
    "Active Timeout",
    "Idle Timeout",
    "TCP Normal Termination",
    "TCP Reset",
    "Exporter Shutdown",
]


def port_group(port: UInt16) -> StaticString:
    if port < 1024:
        return "well-known"
    return "registered" if port < 49152 else "dynamic"


def flags(value: UInt8) -> String:
    var bytes = Array[UInt8, 6](fill=46)
    comptime letters = "UAPRSF"
    comptime for i in range(6):
        if value & UInt8(1 << (5 - i)):
            bytes[i] = letters.as_bytes()[i]
    # SAFETY: all six bytes are ASCII dots or letters.
    return String(unsafe_from_utf8=Span(bytes))


def scope(a: Address, v: Int) -> StaticString:
    if a == Address(0):
        return "unspecified"
    var ip = a[3]
    if v == 4:
        if ip == 0xFFFFFFFF:
            return "broadcast"
        if ip >> 24 == 127:
            return "loopback"
        if ip >> 16 == 0xA9FE:
            return "link_local"
        if ip >> 24 == 10 or ip >> 20 == 0xAC1 or ip >> 16 == 0xC0A8:
            return "private"
        if ip >> 22 == 0x191:
            return "shared"
        if ip >> 28 == 14:
            return "multicast"
    else:
        if a == Address(0, 0, 0, 1):
            return "loopback"
        if a[0] >> 22 == 0x3FA:
            return "link_local"
        if a[0] >> 25 == 126:
            return "private"
        if a[0] >> 24 == 255:
            return "multicast"
    return "global"


def local(s: StaticString) -> Bool:
    return (
        s == "private" or s == "shared" or s == "loopback" or s == "link_local"
    )


def locality(a: StaticString, b: StaticString) -> StaticString:
    if a == "multicast" or b == "multicast":
        return "multicast"
    if a == b and (a == "loopback" or a == "link_local"):
        return a
    if local(a) and local(b):
        return "private"
    if local(a) != local(b):
        return "mixed"
    return "public" if a == "global" and b == "global" else "other"


def _dotted(ip: UInt32, mapped: Bool) -> String:
    """Four decimal octets with an optional IPv4-mapped prefix."""
    # SAFETY: seven prefix bytes, twelve digits and three dots at most.
    # This span contains only ASCII and the returned string owns a copy.
    var bytes = Array[UInt8, 22](fill=0)
    var pos = 0
    if mapped:
        comptime for i in range(7):
            bytes[i] = "::ffff:".as_bytes()[i]
        pos = 7
    comptime for i in range(4):
        comptime if i > 0:
            bytes[pos] = 46
            pos += 1
        var octet = UInt8(ip >> UInt32(24 - 8 * i))
        if octet < 10:
            bytes[pos] = octet + 48
            pos += 1
        else:
            if octet >= 100:
                bytes[pos] = octet // 100 + 48
                pos += 1
            var packed = pair(octet % 100)
            bytes[pos] = UInt8(packed)
            bytes[pos + 1] = UInt8(packed >> 8)
            pos += 2
    return String(unsafe_from_utf8=Span(bytes)[:pos])


def address(ip: Address, version: Int) -> String:
    if version == 4 or (ip[0] == 0 and ip[1] == 0 and ip[2] == 65535):
        return _dotted(ip[3], version != 4)
    var result = String()
    var best = -1
    var length = 1
    var run = 0
    var parts = SIMD[DType.uint16, 8](0)
    comptime for i in range(8):
        parts[i] = UInt16(ip[i // 2] >> UInt32(16 if i % 2 == 0 else 0))
        run = run + 1 if parts[i] == 0 else 0
        if run > length:
            length = run
            best = i + 1 - run
    var j = 0
    while j < 8:
        if j == best:
            result.write("::")
            j += length
        else:
            if j and (best < 0 or j != best + length):
                result.write(":")
            result.write(hex(parts[j], prefix=""))
            j += 1
    return result^


def _calendar(sec: Int) -> Tuple[Int, Int, Int]:
    # March-based Gregorian eras, each containing exactly 146097 days.
    var z = sec // 86400 + 719468
    var era = z // 146097
    var day = z % 146097
    var year = (day - day // 1460 + day // 36524 - day // 146096) // 365
    var doy = day - (365 * year + year // 4 - year // 100)
    var m = (5 * doy + 2) // 153
    var d = doy - (153 * m + 2) // 5 + 1
    m += 3 if m < 10 else -9
    year += era * 400 + Int(m <= 2)
    return year, m, d


def append_timestamp(mut data: List[UInt8], ts: Int64):
    """Emit UTC at whole-second, millisecond or microsecond precision."""
    var sec = Int(ts) // 1_000_000
    var (year, month, day) = _calendar(sec)
    # The year uses at least four digits. Emit a sign and any extra
    # digits first so the fixed-width suffix can handle expanded dates.
    if year < 0 or year > 9999:
        data.append(UInt8(45) if year < 0 else UInt8(43))
        year = abs(year)
        if year >= 10000:
            large_integer(data, UInt64(year // 10000))
            year %= 10000
    var frac = Int(ts) % 1_000_000
    var suffix = 0 if not frac else (7 if frac % 1000 else 4)
    var base = len(data)
    data.resize(unsafe_uninit_length=base + 23 + suffix)
    var dst = data.unsafe_ptr().unsafe_offset(base)

    @inline(.always)
    def two(offset: Int, value: Int) {imm}:
        dst.unsafe_offset(offset).unsafe_bitcast[UInt16]().unsafe_store[
            alignment=1
        ](pair(UInt8(value)))

    # SAFETY: the date and time occupy 19 bytes. The fraction adds
    # either zero, four or seven bytes before the fixed four-byte zone.
    two(0, year // 100)
    two(2, year % 100)
    dst.unsafe_offset(4)[] = 45
    two(5, month)
    dst.unsafe_offset(7)[] = 45
    two(8, day)
    dst.unsafe_offset(10)[] = 32
    two(11, sec // 3600 % 24)
    dst.unsafe_offset(13)[] = 58
    two(14, sec // 60 % 60)
    dst.unsafe_offset(16)[] = 58
    two(17, sec % 60)
    if suffix:
        dst.unsafe_offset(19)[] = 46
        two(20, frac // 10000)
        if suffix == 4:
            dst.unsafe_offset(22)[] = UInt8(frac // 1000 % 10) + 48
        else:
            two(22, frac // 100 % 100)
            two(24, frac % 100)
    dst.unsafe_offset(19 + suffix).unsafe_store[width=4, alignment=1](
        SIMD[DType.uint8, 4](32, 85, 84, 67)
    )
