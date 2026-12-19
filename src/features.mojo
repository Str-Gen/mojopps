"""Streaming feature families. Length, header, payload and window share a count."""

from std.math import sqrt, min, max
from packet import Packet, ACK
from session import Metrics


def ratio(a: Float64, b: Float64) -> Float64:
    return a / b if b != 0 else 0


@fieldwise_init
struct Stats[width: Int = 1](Copyable):
    comptime V = SIMD[DType.float64, Self.width]
    var count: Int64
    var total: Self.V
    var mean: Self.V
    var m2: Self.V
    var low: Self.V
    var high: Self.V

    def __init__(out self):
        self = Self(0, 0, 0, 0, 0, 0)

    @inline(.always)
    def add(mut self, x: Self.V):
        self.count += 1
        self.total += x
        self.low = min(self.low, x) if self.count > 1 else x
        self.high = max(self.high, x)
        var delta = x - self.mean
        self.mean += delta / Float64(self.count)
        self.m2 += delta * (x - self.mean)

    def sd(self) -> Self.V:
        return sqrt(self.m2 / Float64(max(self.count, 1)))

    def lane[i: Int](self) -> Stats[1]:
        return Stats[1](
            self.count,
            self.total[i],
            self.mean[i],
            self.m2[i],
            self.low[i],
            self.high[i],
        )


comptime Values = SIMD[DType.float64, 4]
comptime Flags = SIMD[DType.int64, 8]


struct Series[width: Int](Copyable):
    var sizes: Stats[Self.width]
    var iat: Stats[1]
    var first: Int64
    var last: Int64

    def __init__(out self):
        self.sizes = Stats[Self.width]()
        self.iat = Stats[1]()
        self.first = 0
        self.last = 0

    def add(mut self, ts: Int64, x: SIMD[DType.float64, Self.width]):
        if self.sizes.count:
            self.iat.add(Float64(max(ts - self.last, 0)) / 1000)
            self.first = min(self.first, ts)
            self.last = max(self.last, ts)
        else:
            self.first = ts
            self.last = ts
        self.sizes.add(x)

    def duration(self) -> Float64:
        return Float64(self.last - self.first) / 1000


@inline(.always)
def measurements(p: Packet) -> Values:
    return Values(
        Float64(p.length),
        Float64(p.header),
        Float64(p.payload),
        Float64(p.window),
    )


@inline(.always)
def flag_counts(flags: UInt8) -> Flags:
    # Wire order, with CWR before ECE in RustiFlow's schema.
    comptime shifts = SIMD[DType.uint8, 8](0, 1, 2, 3, 4, 5, 7, 6)
    return ((SIMD[DType.uint8, 8](flags) >> shifts) & 1).cast[.int64]()


struct NFDirection(Copyable):
    var series: Series[1]
    var flags: Flags

    def __init__(out self):
        self.series = Series[1]()
        self.flags = 0


struct NFStream(Metrics):
    """Just frame sizes, interarrival times and directional TCP flags."""

    var all: Series[1]
    var dirs: Array[NFDirection, 2]

    def __init__(out self):
        self.all = Series[1]()
        self.dirs = [NFDirection(), NFDirection()]

    def update(mut self, p: Packet, direction: Int, previous: Int64):
        var length = Float64(p.length)
        self.all.add(p.ts, length)
        self.dirs[direction].series.add(p.ts, length)
        if p.proto() == 6:
            self.dirs[direction].flags += flag_counts(p.flags)


struct Direction(Copyable):
    var series: Series[4]
    var flags: Flags
    var initial: UInt16
    var nonzero: Int64
    var duplicates: Int64
    var zero_window: Int64
    var candidate: Int64
    var retrans: Int64
    var packets: Stats[1]
    var size: Stats[1]
    var duration: Stats[1]

    def __init__(out self):
        self.series = Series[4]()
        self.flags = 0
        self.initial = 0
        self.nonzero = 0
        self.duplicates = 0
        self.zero_window = 0
        self.candidate = -1
        self.retrans = 0
        self.packets = Stats[1]()
        self.size = Stats[1]()
        self.duration = Stats[1]()

    def update(mut self, p: Packet, values: Values):
        if not self.series.sizes.count:
            self.initial = p.window
        self.series.add(p.ts, values)
        self.nonzero += Int64(p.payload != 0)
        if p.proto() == 6:
            self.flags += flag_counts(p.flags)
            self.zero_window += Int64(p.window == 0)
            var key = (Int64(p.ack) << 16) | Int64(p.window)
            var pure = p.flags == ACK and p.payload == 0
            self.duplicates += Int64(pure and self.candidate == key)
            self.candidate = key if pure else -1

    def bulk_rate(self) -> Float64:
        return ratio(self.size.total, self.duration.total / 1000)


struct ICMP(Metrics):
    """The custom projection also reuses these four counters directly."""

    var requests: Int64
    var replies: Int64
    var errors: Int64
    var unreachable: Int64

    def __init__(out self):
        self.requests = 0
        self.replies = 0
        self.errors = 0
        self.unreachable = 0

    def update(mut self, p: Packet, direction: Int, previous: Int64):
        self.add(p)

    def add(mut self, p: Packet):
        var t = p.detail >> 8
        if p.proto() == 1:
            self.requests += Int64(t == 8)
            self.replies += Int64(t == 0)
            self.unreachable += Int64(t == 3)
            self.errors += Int64((t >= 3 and t <= 5) or t == 11 or t == 12)
        elif p.proto() == 58:
            self.requests += Int64(t == 128)
            self.replies += Int64(t == 129)
            self.unreachable += Int64(t == 1)
            self.errors += Int64(t >= 1 and t <= 4)


struct Detailed(Metrics):
    var all: Series[4]
    var dirs: Array[Direction, 2]
    var active: Stats[1]
    var idle: Stats[1]
    var active_start: Int64
    var subflows: Int64
    var icmp: ICMP
    var flags: UInt8
    var bulk_dir: Int
    var bulk_start: Int64
    var bulk_end: Int64
    var bulk_bytes: Int64
    var bulk_count: Int64

    def __init__(out self):
        self.all = Series[4]()
        self.dirs = [Direction(), Direction()]
        self.active = Stats[1]()
        self.idle = Stats[1]()
        self.active_start = 0
        self.subflows = 0
        self.icmp = ICMP()
        self.flags = 0
        self.bulk_dir = 0
        self.bulk_start = 0
        self.bulk_end = 0
        self.bulk_bytes = 0
        self.bulk_count = 0

    def close_bulk(mut self):
        if self.bulk_count >= 4:
            # Keep each side at a constant offset. Dynamic indexing of the
            # large accumulator increased generated kernel size.
            comptime for side in range(2):
                if self.bulk_dir == side:
                    ref d = self.dirs[side]
                    d.packets.add(Float64(self.bulk_count))
                    d.size.add(Float64(self.bulk_bytes))
                    d.duration.add(
                        Float64(self.bulk_end - self.bulk_start) / 1000
                    )
        self.bulk_count = 0

    def close_active(mut self):
        if self.all.last > self.active_start:
            self.active.add(Float64(self.all.last - self.active_start) / 1000)
            self.active_start = self.all.last

    def update(mut self, p: Packet, direction: Int, previous: Int64):
        self.add[True](p, direction, previous)

    def add[
        directional: Bool
    ](mut self, p: Packet, direction: Int, previous: Int64):
        """Keep cross-direction bulks in order even with separate side updates.
        """
        var gap = p.ts - previous
        if not self.subflows:
            self.subflows = 1
            self.active_start = p.ts
        elif gap > 1_000_000:
            self.subflows += 1
            if gap > 5_000_000:
                self.close_active()
                self.idle.add(Float64(gap) / 1000)
                self.active_start = p.ts
        if p.length:
            if (
                not self.bulk_count
                or direction != self.bulk_dir
                or p.ts - self.bulk_end > 1_000_000
            ):
                self.close_bulk()
                self.bulk_dir = direction
                self.bulk_bytes = 0
                self.bulk_start = p.ts
                self.bulk_end = p.ts
            self.bulk_count += 1
            self.bulk_bytes += Int64(p.length)
            self.bulk_start = min(self.bulk_start, p.ts)
            self.bulk_end = max(self.bulk_end, p.ts)
        var values = measurements(p)
        self.all.add(p.ts, values)
        comptime if directional:
            comptime for side in range(2):
                if direction == side:
                    self.dirs[side].update(p, values)
        self.flags |= p.flags
        self.icmp.add(p)
