"""UNSW-NB15 features and the offline 100-connection lookahead window."""

from parquet import Output, RowBuffer
from packet import Packet, SYN, ACK, RST
from session import Metrics, Flow, Session, RESET, FINISHED, OPEN
from application import Application
from features import Stats, ratio
from export import Row
from text import address


def service(proto: UInt8, port: UInt16) -> StaticString:
    if proto == 6 or proto == 17:
        if port == 53:
            return "dns"
        if port == 1812 or port == 1813:
            return "radius"
    if proto == 17:
        if port == 161 or port == 162:
            return "snmp"
        if port == 67 or port == 68:
            return "dhcp"
    elif proto == 6:
        match port:
            case 20:
                return "ftp-data"
            case 21:
                return "ftp"
            case 22:
                return "ssh"
            case 25 | 587:
                return "smtp"
            case 80 | 8000 | 8080:
                return "http"
            case 110:
                return "pop3"
            case 143:
                return "imap"
            case 443:
                return "ssl"
            case 6667:
                return "irc"
            case _:
                pass
    return "-"


def ttl_code(state: StaticString, src: UInt8, dst: UInt8) -> Int:
    if (
        state == "FIN"
        and (src == 62 or src == 63 or src >= 254)
        and (dst == 252 or dst == 253)
    ):
        return 1
    if state == "INT" and (src == 0 or src == 62 or src == 254) and not dst:
        return 2
    if (
        state == "CON"
        and (src == 62 or src == 254)
        and (dst == 60 or dst == 252 or dst == 253)
    ):
        return 3
    if src == 254:
        if state == "ACC" and dst == 252:
            return 4
        if state == "CLO" and dst == 252:
            return 5
        if state == "REQ" and not dst:
            return 6
    return 0


@fieldwise_init
struct Side(Copyable):
    var size: Int64
    var count: Int64
    var ttl: UInt8
    var window: UInt16
    var seq: UInt32
    var retrans: Int64
    var last: Int64
    var iat: Stats[1]

    def __init__(out self):
        self = Self(0, 0, 0, 0, 0, 0, 0, Stats[1]())

    def observe(mut self, p: Packet):
        if not self.count:
            self.ttl = p.ttl
            self.window = p.window
            self.seq = p.seq
            self.last = p.ts
        else:
            self.iat.add(Float64(max(p.ts - self.last, 0)) / 1000)
            self.last = max(self.last, p.ts)
        self.count += 1
        self.size += Int64(p.length)

    def mean(self) -> Int64:
        return self.size // max(self.count, 1)

    def load(self, seconds: Float64) -> Float64:
        return ratio(Float64(self.size - self.mean()) * 8, seconds)


@fieldwise_init
struct Setup(TrivialRegisterPassable):
    var step: Int
    var time: Int64
    var expected: UInt32
    var synack: Int64
    var ackdat: Int64

    def observe(mut self, p: Packet, d: Int):
        var bits = p.flags & (SYN | ACK)
        if self.step == 0:
            if d or bits != SYN:
                return
        elif self.expected != p.ack or p.ts < self.time:
            return
        elif self.step == 1 and d == 1 and bits == (ACK | SYN):
            self.synack = p.ts - self.time
        elif self.step == 2 and not d and bits == ACK and not (p.flags & RST):
            self.ackdat = p.ts - self.time
        else:
            return
        self.step += 1
        self.time = p.ts
        self.expected = p.seq + 1 + UInt32(p.payload)


@fieldwise_init
struct Unsw(Metrics):
    var dirs: Array[Side, 2]
    var setup: Setup
    var app: Application
    var name: StaticString
    var client: Int

    def __init__(out self):
        self = Self(
            [Side(), Side()], Setup(0, 0, 0, 0, 0), Application(), "-", 0
        )

    def inspect(
        mut self, key: Packet, p: Packet, d: Int, data: ImmSpan[UInt8, _]
    ):
        if not self.dirs[0].count and not self.dirs[1].count:
            self.name = service(key.proto(), key.dport)
            if self.name == "-":
                self.client = 1
                self.name = service(key.proto(), key.sport)
        if self.name == "http":
            self.app.http(p, data, self.client == d)
        elif self.name == "ftp" and self.client == d:
            self.app.ftp(p, data)

    def update(mut self, p: Packet, direction: Int, previous: Int64):
        self.dirs[direction].observe(p)
        if p.proto() == 6:
            self.setup.observe(p, direction)

    def state(self, s: Session, cause: Int) -> StaticString:
        var protocol = s.key.proto()
        var bidirectional = self.dirs[0].count > 0 and self.dirs[1].count > 0
        if protocol == 6:
            if cause == RESET:
                return "RST"
            if cause == FINISHED:
                return "FIN"
            if s.peers[0].fin_end >= 0 or s.peers[1].fin_end >= 0:
                return "CLO"
            if s.handshake:
                return "CON"
            if self.setup.step == 2:
                return "ACC"
            if self.setup.step == 1:
                return "REQ"
        elif protocol == 1 or protocol == 58:
            var t = Int(s.key.detail >> 8)
            if t == (8 if protocol == 1 else 128):
                return "ECO"
            if t == (0 if protocol == 1 else 129):
                return "ECR"
            if t == (3 if protocol == 1 else 1):
                return "URN"
            if t == (11 if protocol == 1 else 3):
                return "TXD"
            return "-"
        return "CON" if bidirectional else "INT"

    def write[
        typed: Bool
    ](mut self, mut buf: RowBuffer, s: Session, cause: Int, clean: Bool):
        var row = Row[typed, origin_of(buf)](Pointer(to=buf), True)
        ref a = self.dirs[0]
        ref b = self.dirs[1]
        var p = s.key
        if not clean:
            row.add(
                address(p.src, p.version()),
                p.sport,
                address(p.dst, p.version()),
                p.dport,
            )
        var proto = "tcp" if p.proto() == 6 else (
            "udp" if p.proto()
            == 17 else ("icmp" if p.proto() == 1 else "ipv6-icmp")
        )
        var state = self.state(s, cause)
        var seconds = Float64(s.last - s.first) / 1e6
        row.add(
            proto,
            state,
            seconds,
            a.size,
            b.size,
            a.ttl,
            b.ttl,
            a.retrans,
            b.retrans,
            self.name,
            a.load(seconds),
            b.load(seconds),
            a.count,
            b.count,
            a.window,
            b.window,
        )
        if not clean:
            row.add(a.seq, b.seq)
        var (methods, size, login, commands) = self.app.fields(self.name)
        row.add(a.mean(), b.mean(), methods, size, a.iat.sd(), b.iat.sd())
        if not clean:
            row.add(s.first // 1_000_000, s.last // 1_000_000)
        var synack = Float64(self.setup.synack) / 1e6
        var ackdat = Float64(self.setup.ackdat) / 1e6
        row.add(
            a.iat.mean,
            b.iat.mean,
            synack + ackdat,
            synack,
            ackdat,
            Int(p.src == p.dst and p.sport == p.dport),
            ttl_code(state, a.ttl, b.ttl),
            methods,
            login,
            commands,
        )


struct Connection(Copyable):
    """Retain a row prefix and sort key, never the stream buffers."""

    var key: Packet
    var first: Int64
    var last: Int64
    var name: StaticString
    var completed: Bool
    var prefix: RowBuffer

    def __init__(
        out self, mut flow: Flow[Unsw], cause: Int, clean: Bool, binary: Bool
    ):
        self.key = flow.session.key
        self.first = flow.session.first
        self.last = flow.session.last
        self.name = flow.metrics.name
        self.completed = cause != OPEN
        self.prefix = RowBuffer(0 if binary else 192)
        if binary:
            flow.metrics.write[True](self.prefix, flow.session, cause, clean)
        else:
            flow.metrics.write[False](self.prefix, flow.session, cause, clean)

    def before(self, other: Self) -> Bool:
        if self.last != other.last:
            return self.last < other.last
        if self.first != other.first:
            return self.first < other.first
        var a = self.key
        var b = other.key
        if a.version() != b.version():
            return a.version() < b.version()
        comptime for i in range(4):
            if a.src[i] != b.src[i]:
                return a.src[i] < b.src[i]
        if a.sport != b.sport:
            return a.sport < b.sport
        comptime for i in range(4):
            if a.dst[i] != b.dst[i]:
                return a.dst[i] < b.dst[i]
        if a.dport != b.dport:
            return a.dport < b.dport
        return a.proto() < b.proto()

    def indicators(self, other: Self) -> SIMD[DType.uint16, 8]:
        ref a = self.key
        ref b = other.key
        var same = self.name == other.name
        var src = a.version() == b.version() and a.src == b.src
        var dst = a.version() == b.version() and a.dst == b.dst
        return SIMD[DType.uint16, 8](
            UInt16(src and same),
            UInt16(dst and same),
            UInt16(dst),
            UInt16(src),
            UInt16(src and a.dport == b.dport),
            UInt16(dst and a.sport == b.sport),
            UInt16(src and dst),
            0,
        )


def write_connections(
    mut rows: List[Connection],
    watermark: Int64,
    final: Bool,
    mut file: Output,
) raises:
    # RustiFlow counts the current row and the *next* 99 completed
    # connections in end-time order. Snapshots never displace completions.
    var n = len(rows)
    if n == 0 or (not final and n < 100):
        return
    var order = List[Int](capacity=n)
    for i in range(n):
        order.append(i)

    def before(i: Int, j: Int) {imm} -> Bool:
        return rows[i].before(rows[j])

    sort[stable=True](order, before)
    var stop = n if final else 0
    var completed = 0
    var successor = List[Int](length=n, fill=n)
    var nxt = n
    for i in range(n - 1, -1, -1):
        successor[i] = nxt
        ref connection = rows[order[i]]
        if connection.completed:
            nxt = i
            if not final and connection.last < watermark:
                completed += 1
                if completed == 99:
                    stop = i
    if not stop:
        return
    var buf = RowBuffer()
    for i in range(stop):
        ref row = rows[order[i]]
        var counts = SIMD[DType.uint16, 8](1)
        var j = successor[i]
        for _ in range(99):
            if j == n:
                break
            counts += row.indicators(rows[order[j]])
            j = successor[j]
        buf.data.extend(Span(row.prefix.data))
        if len(file.columns):
            buf.numbers.extend(Span(row.prefix.numbers))
            comptime for k in range(7):
                buf.value(counts[k])
        else:
            comptime for k in range(7):
                buf.data.append(44)
                buf.csv(counts[k])
            buf.data.append(10)
        if buf.byte_count() >= (1 << 20):
            file.write(buf)
            buf.clear()
    file.write(buf)
    if not final:
        var remaining = List[Connection](capacity=n - stop)
        for i in range(stop, n):
            remaining.append(rows[order[i]].copy())
        rows = remaining^
