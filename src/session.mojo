"""RustiFlow's bidirectional TCP state machine and timeout policy."""

from packet import Packet, FIN, SYN, RST, ACK

comptime OPEN = 0
comptime ACTIVE = 1
comptime IDLE = 2
comptime FINISHED = 3
comptime RESET = 4
comptime SHUTDOWN = 5


@fieldwise_init
struct Policy(TrivialRegisterPassable):
    # First expired microsecond. RustiFlow compares *whole* seconds strictly.
    var active: Int64
    var idle: Int64
    var early: Int64


def covers(ack: Int64, expected: Int64) -> Bool:
    # Negative one denotes missing. Zero is a valid serial after wrap.
    return ack >= 0 and expected >= 0 and Int32(ack - expected) >= 0


@fieldwise_init
struct Peer(TrivialRegisterPassable):
    var highest: Int64
    var fin_end: Int64
    var fin_ack: Int64

    def observe(mut self, p: Packet):
        if p.flags & ACK:
            var ack = Int64(p.ack)
            if self.highest < 0 or covers(ack, self.highest):
                self.highest = ack
            if (p.flags & FIN) and self.fin_ack < 0:
                self.fin_ack = ack
        if (p.flags & FIN) and self.fin_end < 0:
            self.fin_end = Int64(p.seq + UInt32(p.payload) + 1)


struct Session(Copyable):
    var key: Packet
    var first: Int64
    var last: Int64
    var next_export: Int64
    var peers: Array[Peer, 2]
    var expected: Int64
    var response: Int64
    var syn: Bool
    var handshake: Bool
    var initial_response: Bool

    def __init__(out self, p: Packet, policy: Policy):
        self.key = p
        # A capture can start in the middle of the handshake. RustiFlow
        # treats the sender of a first SYN+ACK as the responder.
        self.initial_response = p.proto() == 6 and (p.flags & (SYN | ACK)) == (
            SYN | ACK
        )
        if self.initial_response:
            self.key.src = p.dst
            self.key.sport = p.dport
            self.key.dst = p.src
            self.key.dport = p.sport
        self.first = p.ts
        self.last = p.ts
        self.next_export = p.ts + policy.early
        self.peers = Array[Peer, 2](fill=Peer(-1, -1, -1))
        self.expected = -1
        self.response = -1
        self.syn = False
        self.handshake = False

    def direction(self, p: Packet, offset: Int = 0) -> Int:
        # Even identical endpoints have an unambiguous first SYN+ACK.
        # A worker reading the initial session throughout a batch must
        # apply this exception to the first packet only.
        return Int(
            (not offset and self.initial_response) or not self.key.forward(p)
        )

    def deadline(self, policy: Policy) -> Int64:
        return min(self.first + policy.active, self.last + policy.idle)

    def expired(self, now: Int64, policy: Policy) -> Int:
        if now >= self.first + policy.active:
            return ACTIVE
        if now >= self.last + policy.idle:
            return IDLE
        return OPEN

    def observe(mut self, p: Packet, d: Int) -> Int:
        self.initial_response = False
        self.first = min(self.first, p.ts)
        self.last = max(self.last, p.ts)
        if p.proto() != 6:
            return OPEN
        if not self.handshake:
            var bits = p.flags & (ACK | SYN)
            if d == 0:
                if bits == SYN:
                    self.syn = True
                elif bits == ACK:
                    self.response = Int64(p.ack)
            elif bits == ACK | SYN:
                self.expected = Int64(p.seq + 1)
            self.handshake = self.syn and covers(self.response, self.expected)
        # Direction is always 0 or 1. Constant field offsets let the
        # optimizer separate each side of the session in the packet loop.
        comptime for side in range(2):
            if d == side:
                self.peers[side].observe(p)
        if covers(self.peers[0].highest, self.peers[1].fin_end) and covers(
            self.peers[1].highest, self.peers[0].fin_end
        ):
            return FINISHED
        return RESET if p.flags & RST else OPEN

    def snapshot(mut self, ts: Int64, interval: Int64) -> Bool:
        if interval == 0 or ts < self.next_export:
            return False
        self.next_export = ts + interval - (ts - self.first) % interval
        return True

    def style(self, cause: Int) -> StaticString:
        if self.key.proto() != 6:
            return "not_applicable"
        if cause == RESET:
            return "reset"
        var a = self.peers[0]
        var b = self.peers[1]
        if cause == FINISHED:
            if (
                a.fin_ack >= 0
                and b.fin_ack >= 0
                and not covers(a.fin_ack, b.fin_end)
                and not covers(b.fin_ack, a.fin_end)
            ):
                return "simultaneous_fin"
            return "four_way_fin"
        if a.fin_end >= 0 and b.fin_end >= 0:
            return "bidirectional_fin"
        if a.fin_end >= 0 or b.fin_end >= 0:
            return "half_close"
        return "none"


trait Metrics(Copyable, Deinitable):
    """The selected schema determines the storage and per-packet work."""

    def __init__(out self):
        ...

    def update(mut self, p: Packet, direction: Int, previous: Int64):
        ...


struct Totals(Metrics, TrivialRegisterPassable):
    var count: Int64
    var size: Int64
    var flags: UInt8

    def __init__(out self):
        self.count = 0
        self.size = 0
        self.flags = 0

    def update(mut self, p: Packet, direction: Int, previous: Int64):
        self.count += 1
        self.size += Int64(p.length)
        self.flags |= p.flags


struct Flow[M: Metrics](Copyable):
    var session: Session
    var metrics: Self.M

    def __init__(out self, p: Packet, policy: Policy):
        self.session = Session(p, policy)
        self.metrics = Self.M()

    def update(mut self, p: Packet) -> Int:
        var d = self.session.direction(p)
        self.metrics.update(p, d, self.session.last)
        return self.session.observe(p, d)
