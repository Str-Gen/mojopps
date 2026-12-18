"""A single wire decoder for host threads and accelerator work items."""

from std.bit import byte_swap
from capture import Frame, word

comptime Address = SIMD[DType.uint32, 4]
comptime FIN = 1
comptime SYN = 2
comptime RST = 4
comptime ACK = 16


@fieldwise_init
struct Packet(TrivialRegisterPassable):
    """One cache line. The high bit of kind distinguishes IPv6 from IPv4."""

    var src: Address
    var dst: Address
    var ts: Int64
    var seq: UInt32
    var ack: UInt32
    var sport: UInt16
    var dport: UInt16
    var length: UInt16
    var payload: UInt16
    var window: UInt16
    # ICMP type and code, or a complete TCP payload offset for UNSW.
    # The two uses are mutually exclusive so Packet stays 64 bytes.
    var detail: UInt16
    var kind: UInt8
    var flags: UInt8
    var header: UInt8
    var ttl: UInt8

    def __init__(out self, ts: Int64 = 0):
        self = Self(0, 0, ts, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)

    def proto(self) -> UInt8:
        return self.kind & 127

    def version(self) -> Int:
        return 6 if self.kind > 127 else 4

    def fingerprint(self) -> UInt32:
        # Mix endpoints before adding, so swapping ports alone changes
        # the bucket. Always compare both complete endpoints on a hit.
        var a = self.src ^ (self.src >> 16)
        var b = self.dst ^ (self.dst >> 16)
        var x = a * 0x9E3779B1 + UInt32(self.sport)
        var y = b * 0x9E3779B1 + UInt32(self.dport)
        var h = ((x ^ (x >> 13)) + (y ^ (y >> 13))).reduce_add() + UInt32(
            self.kind
        )
        h = (h ^ (h >> 16)) * 0x7FEB352D
        # A second avalanche matters for high bits. A fixed address pair
        # and a consecutive port range otherwise reach very few owners.
        h = (h ^ (h >> 15)) * 0x846CA68B
        return h ^ (h >> 16)

    def forward(self, other: Self) -> Bool:
        return self.src == other.src and self.sport == other.sport

    def matches(self, other: Self) -> Bool:
        if self.kind != other.kind:
            return False
        return (
            self.forward(other)
            and self.dst == other.dst
            and self.dport == other.dport
        ) or (
            self.src == other.dst
            and self.sport == other.dport
            and self.dst == other.src
            and self.dport == other.sport
        )


@inline(.always)
def decode[
    inspect: Bool = False
](data: ImmPointer[UInt8, _], frame: Frame) -> Packet:
    var n = Int(frame.captured())
    if n < 14:
        return Packet(frame.ts)
    # SAFETY: the framer bounds each complete frame. All offsets below
    # are checked against both the frame and the declared IP length.
    var p = data.unsafe_offset(Int(frame.offset))
    var l3 = 14
    var et = word[.uint16](p, 12)
    if et != 0x0800 and et != 0x86DD and et != 0x8100:
        if n < 16:
            return Packet(frame.ts)
        l3 = 16
        et = word[.uint16](p, 14)
    if et == 0x8100:
        l3 += 4
        if n < l3:
            return Packet(frame.ts)
        et = word[.uint16](p, l3 - 2)

    var result = Packet()
    result.ts = frame.ts
    var pos: Int
    var end: Int
    var declared: Int
    var fragmented = False
    if et == 0x0800 and n >= l3 + 20:
        if word[.uint16](p, l3 + 6) & 0x1FFF:
            return Packet(frame.ts)
        var ihl = Int(p.unsafe_offset(l3)[] & 15) * 4
        result.length = word[.uint16](p, l3 + 2)
        pos = l3 + max(20, ihl)
        declared = pos + Int(result.length) - ihl
        end = min(n, declared)
        comptime if inspect:
            fragmented = (word[.uint16](p, l3 + 6) & 0x2000) != 0
        result.kind = p.unsafe_offset(l3 + 9)[]
        if result.kind > 127:
            return Packet(frame.ts)
        result.ttl = p.unsafe_offset(l3 + 8)[]
        result.src[3] = word(p, l3 + 12)
        result.dst[3] = word(p, l3 + 16)
    elif et == 0x86DD and n >= l3 + 40:
        pos = l3 + 40
        declared = pos + Int(word[.uint16](p, l3 + 4))
        end = min(n, declared)
        var proto = p.unsafe_offset(l3 + 6)[]
        for _ in range(8):
            if proto == 6 or proto == 17 or proto == 58 or proto == 1:
                break
            if end - pos < 4:
                return Packet(frame.ts)
            var size = Int(p.unsafe_offset(pos + 1)[])
            match proto:
                case 0 | 43 | 60 | 135 | 139 | 140:
                    size = (size + 1) * 8
                case 44:
                    if word[.uint16](p, pos + 2) & 0xFFF8:
                        return Packet(frame.ts)
                    comptime if inspect:
                        fragmented |= (word[.uint16](p, pos + 2) & 1) != 0
                    size = 8
                case 51:
                    size = (size + 2) * 4
                case _:
                    return Packet(frame.ts)
            proto = p.unsafe_offset(pos)[]
            pos += size
        if proto > 127:
            return Packet(frame.ts)
        result.kind = proto | 128
        result.ttl = p.unsafe_offset(l3 + 7)[]
        comptime if inspect:
            result.length = UInt16(min(65535, declared - l3))
        else:
            result.length = UInt16(n - l3)
        var ip = p.unsafe_offset(l3 + 8).unsafe_bitcast[UInt32]()
        result.src = byte_swap(ip.unsafe_load[width=4, alignment=1]())
        result.dst = byte_swap(ip.unsafe_load[width=4, alignment=1](4))
    else:
        return Packet(frame.ts)

    var available = end - pos
    if available < 8:
        return Packet(frame.ts)
    # Never extend a read past the captured prefix. For the opt-in wire
    # estimate only, let mutually consistent record and IP lengths recover
    # statistics that depend on the missing byte count.
    var measured = available
    comptime if not inspect:
        var original = frame.original(data)
        if original > n and declared <= original and original - l3 <= 65535:
            if et == 0x86DD:
                result.length = UInt16(original - l3)
                measured = declared - pos
            elif declared == l3 + Int(result.length):
                measured = declared - pos
    result.header = 8
    result.payload = UInt16(measured - 8)
    match result.proto():
        case 6:
            if available < 20:
                return Packet(frame.ts)
            result.header = (p.unsafe_offset(pos + 12)[] >> 4) * 4
            result.payload = UInt16(
                max(0, measured - max(20, Int(result.header)))
            )
            comptime if inspect:
                # The application profile counts declared segment lengths
                # but only inspects complete payloads up to 16 KiB.
                var start = pos + Int(result.header)
                if not fragmented and result.header >= 20 and start <= declared:
                    result.payload = UInt16(declared - start)
                    if result.payload <= 16384 and declared <= n:
                        result.detail = UInt16(start)
            result.flags = p.unsafe_offset(pos + 13)[]
            result.window = word[.uint16](p, pos + 14)
            result.seq = word(p, pos + 4)
            result.ack = word(p, pos + 8)
        case 17:
            pass
        case 1 | 58:
            result.detail = word[.uint16](p, pos)
            return result
        case _:
            return Packet(frame.ts)
    result.sport = word[.uint16](p, pos)
    result.dport = word[.uint16](p, pos + 2)
    return result
