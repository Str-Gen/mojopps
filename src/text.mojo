"""RustiFlow's address, time and category spellings, in UTC."""

from packet import Address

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
    var s = String()
    comptime letters = "UAPRSF"
    comptime for i in range(6):
        if value & UInt8(1 << (5 - i)):
            s.write(letters[byte=i])
        else:
            s.write(".")
    return s^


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


def address(ip: Address, version: Int) -> String:
    var result = String()
    if version == 4 or (ip[0] == 0 and ip[1] == 0 and ip[2] == 65535):
        if version != 4:
            result.write("::ffff:")
        var x = ip[3]
        result.write(
            x >> 24, ".", (x >> 16) & 255, ".", (x >> 8) & 255, ".", x & 255
        )
        return result^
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


def digits(mut s: String, n: Int, width: Int):
    var limit = 10
    for _ in range(1, width):
        if n < limit:
            s.write("0")
        limit *= 10
    s.write(n)


def timestamp(ts: Int64) -> String:
    # March-based Gregorian eras, each containing exactly 146097 days.
    var sec = Int(ts) // 1_000_000
    var z = sec // 86400 + 719468
    var era = z // 146097
    var day = z % 146097
    var year = (day - day // 1460 + day // 36524 - day // 146096) // 365
    var doy = day - (365 * year + year // 4 - year // 100)
    var m = (5 * doy + 2) // 153
    var d = doy - (153 * m + 2) // 5 + 1
    m += 3 if m < 10 else -9
    year += era * 400 + Int(m <= 2)
    var s = String(capacity_bytes=36)
    if year < 0:
        s.write("-")
    elif year >= 10000:
        s.write("+")
    digits(s, abs(year), 4)
    s.write("-")
    digits(s, m, 2)
    s.write("-")
    digits(s, d, 2)
    s.write(" ")
    digits(s, sec // 3600 % 24, 2)
    s.write(":")
    digits(s, sec // 60 % 60, 2)
    s.write(":")
    digits(s, sec % 60, 2)
    var frac = Int(ts) % 1_000_000
    if frac:
        s.write(".")
        if frac % 1000:
            digits(s, frac, 6)
        else:
            digits(s, frac // 1000, 3)
    s.write(" UTC")
    return s^
