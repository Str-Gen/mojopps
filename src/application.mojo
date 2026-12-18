"""Bounded TCP stream inspection for the UNSW-NB15 content features."""

from packet import Packet, SYN

comptime HEADER = 0
comptime FIXED = 1
comptime UNTIL_CLOSE = 2
comptime CHUNK_SIZE = 3
comptime CHUNK_DATA = 4
comptime CHUNK_END = 5
comptime TRAILERS = 6


def find(data: ImmSpan[UInt8, _], byte: UInt8, var i: Int = 0) -> Int:
    while i < len(data) and data[i] != byte:
        i += 1
    return i


def lower(c: UInt8) -> UInt8:
    return c + 32 if 65 <= c <= 90 else c


def matches(data: ImmSpan[UInt8, _], word: StaticString) -> Bool:
    var s = word.as_bytes()
    if len(s) != len(data):
        return False
    for i in range(len(s)):
        if lower(data[i]) != s[i]:
            return False
    return True


def number(data: ImmSpan[UInt8, _], base: UInt64 = 10) -> Optional[UInt64]:
    if not len(data):
        return None
    var value: UInt64 = 0
    for b in data:
        var digit: Int
        if 48 <= b <= 57:
            digit = Int(b) - 48
        elif base == 16 and 97 <= lower(b) <= 102:
            digit = Int(lower(b)) - 87
        else:
            return None
        if value > (UInt64.max - UInt64(digit)) // base:
            return None
        value = value * base + UInt64(digit)
    return value


def line_end(buf: List[UInt8]) -> Bool:
    var n = len(buf)
    return n >= 2 and buf[n - 2] == 13 and buf[n - 1] == 10


@fieldwise_init
struct Message(TrivialRegisterPassable):
    # Request kinds are 0 (ordinary), 1 (HEAD) or 2 (CONNECT).
    # Response kinds are the numeric HTTP status.
    var kind: Int
    var body: Int
    var length: UInt64
    var encoded: Bool


def message(data: ImmSpan[UInt8, _], request: Bool) -> Optional[Message]:
    """Read an HTTP/1 header block without treating captured bytes as UTF-8."""
    var end = find(data, 13)
    if end < 12 or end + 1 >= len(data) or data[end + 1] != 10:
        return None
    var kind = 0
    if request:
        var sep = find(data, 32)
        if sep == 0 or sep + 10 > end or data[end - 9] != 32:
            return None
        var method = data[:sep]
        if matches(method, "head"):
            kind = 1
        elif matches(method, "connect"):
            kind = 2
    else:
        if data[8] != 32:
            return None
        guard case .some(status) = number(data[9:12]) else:
            return None
        kind = Int(status)
    var version = end - 8 if request else 0
    if not matches(data[version : version + 7], "http/1.") or not (
        48 <= data[version + 7] <= 49
    ):
        return None
    var length: UInt64 = 0
    var known = False
    var encoded = False
    var chunked = False
    var start = end + 2
    var count = 0
    while start < len(data) - 2:
        end = find(data, 13, start)
        var sep = find(data, 58, start)
        if (
            count == 64
            or sep <= start
            or sep >= end
            or end + 1 >= len(data)
            or data[end + 1] != 10
        ):
            return None
        var name = data[start:sep]
        var left = sep + 1
        var right = end
        while left < right and (data[left] == 32 or data[left] == 9):
            left += 1
        while left < right and (data[right - 1] == 32 or data[right - 1] == 9):
            right -= 1
        var value = data[left:right]
        if matches(name, "content-length"):
            guard case .some(size) = number(value) else:
                return None
            if known and length != size:
                return None
            known = True
            length = size
        elif matches(name, "transfer-encoding"):
            if chunked or not matches(value, "chunked"):
                return None
            chunked = True
        elif matches(name, "content-encoding"):
            encoded |= not matches(value, "identity")
        start = end + 2
        count += 1
    var body = FIXED if length else HEADER
    if chunked:
        body = CHUNK_SIZE
    elif not (known or request):
        body = UNTIL_CLOSE
    return Message(kind, body, length, encoded)


@fieldwise_init
struct Stream(Copyable):
    var expected: Int64
    var incomplete: Bool
    var buf: List[UInt8]
    var body: Int
    var remaining: UInt64

    def __init__(out self):
        self = Self(-1, False, List[UInt8](), HEADER, 0)

    def advance(mut self, p: Packet) -> Int:
        # Count each TCP byte once. Once a gap or truncation invalidates
        # framing, that direction reports -1 rather than partial counts.
        if not p.detail or self.incomplete:
            self.incomplete = True
            return -1
        var syn = (p.flags & SYN) != 0
        var seq = p.seq + UInt32(syn)
        if self.expected < 0 and (syn or p.payload):
            self.expected = Int64(seq)
        if not p.payload:
            return 0
        var overlap = Int(Int32(UInt32(self.expected) - seq))
        if overlap < 0:
            self.incomplete = True
            return -1
        self.expected = Int64(
            UInt32(self.expected) + UInt32(max(0, Int(p.payload) - overlap))
        )
        return overlap

    def complete(self) -> Bool:
        return (
            not self.incomplete
            and not len(self.buf)
            and (self.body == HEADER or self.body == UNTIL_CLOSE)
        )

    def chunk_line(mut self):
        var n = len(self.buf) - 2
        if self.body == CHUNK_SIZE:
            var stop = min(find(self.buf, 59), min(find(self.buf, 32), n))
            guard case .some(size) = number(Span(self.buf)[:stop], 16) else:
                self.incomplete = True
                return
            self.remaining = size
            self.body = CHUNK_DATA if size else TRAILERS
        elif self.body == CHUNK_END:
            self.incomplete = n != 0
            self.body = CHUNK_SIZE
        elif not n:
            self.body = HEADER
        self.buf.clear()


@fieldwise_init
struct Application(Copyable):
    var streams: Array[Stream, 2]
    var pending: List[Int]
    var methods: Int64
    var response: Int64
    var unknown: Bool
    var tunnel: Bool
    var user: Bool
    var password: Bool
    var commands: Int64

    def __init__(out self):
        self = Self(
            [Stream(), Stream()],
            List[Int](),
            0,
            0,
            False,
            False,
            False,
            False,
            0,
        )

    def ftp(mut self, p: Packet, data: ImmSpan[UInt8, _]):
        ref stream = self.streams[0]
        var i = stream.advance(p)
        if i < 0:
            return
        while i < len(data):
            if len(stream.buf) == 8192:
                stream.incomplete = True
                return
            stream.buf.append(data[i])
            i += 1
            if line_end(stream.buf):
                var n = len(stream.buf) - 2
                var stop = min(find(stream.buf, 32), n)
                var valid = 3 <= stop <= 5
                for j in range(stop):
                    valid &= 97 <= lower(stream.buf[j]) <= 122
                if valid:
                    self.commands += 1
                    var arg = False
                    for j in range(stop, n):
                        arg |= stream.buf[j] > 32
                    var cmd = Span(stream.buf)[:stop]
                    self.user |= arg and matches(cmd, "user")
                    self.password |= arg and matches(cmd, "pass")
                    if matches(cmd, "auth"):
                        stream.incomplete = True
                        return
                stream.buf.clear()

    def http(mut self, p: Packet, data: ImmSpan[UInt8, _], request: Bool):
        if self.tunnel:
            return
        ref stream = self.streams[Int(not request)]
        var i = stream.advance(p)
        if i < 0:
            return
        while i < len(data) and not stream.incomplete:
            if (
                stream.body == FIXED
                or stream.body == CHUNK_DATA
                or stream.body == UNTIL_CLOSE
            ):
                var count = len(data) - i
                if stream.body != UNTIL_CLOSE:
                    count = Int(min(UInt64(count), stream.remaining))
                    stream.remaining -= UInt64(count)
                    if not stream.remaining:
                        stream.body = (
                            HEADER if stream.body == FIXED else CHUNK_END
                        )
                i += count
                if not request:
                    self.response += Int64(count)
                continue
            stream.buf.append(data[i])
            i += 1
            var n = len(stream.buf)
            if stream.body != HEADER:
                if line_end(stream.buf):
                    stream.chunk_line()
                elif n == 8192:
                    stream.incomplete = True
                continue
            if (
                n < 4
                or not line_end(stream.buf)
                or stream.buf[n - 4] != 13
                or stream.buf[n - 3] != 10
            ):
                stream.incomplete = n == 8192
                continue
            var parsed = message(stream.buf, request)
            stream.buf.clear()
            guard case .some(msg) = parsed else:
                stream.incomplete = True
                return
            if request:
                if len(self.pending) == 128:
                    stream.incomplete = True
                    return
                self.pending.append(msg.kind)
                self.methods += 1
            else:
                var method = -1
                var status = msg.kind
                if len(self.pending):
                    method = self.pending[0]
                    if status >= 200 or status == 101:
                        _ = self.pending.pop(0)
                if status == 101 or (method == 2 and 200 <= status < 300):
                    self.tunnel = True
                    return
                if (
                    method == 1
                    or status < 200
                    or status == 204
                    or status == 304
                ):
                    continue
                self.unknown |= msg.encoded
            stream.body = msg.body
            stream.remaining = msg.length

    def fields(
        self, service: StaticString
    ) -> Tuple[Int64, Int64, Int64, Int64]:
        if service == "http":
            var methods = self.methods if self.streams[0].complete() else Int64(
                -1
            )
            var size = self.response if self.streams[
                1
            ].complete() and not self.unknown else Int64(-1)
            return methods, size, 0, 0
        if service == "ftp":
            if self.streams[0].incomplete:
                return 0, 0, -1, -1
            return 0, 0, Int64(self.user and self.password), self.commands
        return 0, 0, 0, 0
