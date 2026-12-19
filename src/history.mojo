"""TCP sequence intervals on a sparse host list or a bounded device slice."""

from packet import Packet, FIN, SYN

comptime MAX_INTERVALS = 1 << 10


@fieldwise_init
struct Interval(TrivialRegisterPassable):
    var start: Int64
    var end: Int64


trait Ranges:
    def count(self) -> Int:
        ...

    def at(self, i: Int) -> Interval:
        ...

    def set(mut self, i: Int, x: Interval):
        ...

    def replace(mut self, i: Int, stop: Int, x: Interval):
        ...

    def observe(mut self, p: Packet) -> Int64:
        var length = (
            Int64(p.payload)
            + Int64(p.flags & FIN)
            + Int64((p.flags & SYN) != 0)
        )
        if length == 0:
            return 0
        var n = self.count()
        var start = Int64(p.seq)
        if n:
            var last = self.at(n - 1)
            start = last.end + Int64(Int32(p.seq - UInt32(last.end)))
            if start >= last.start and start <= last.end:
                var overlap = start < last.end
                last.end = max(last.end, start + length)
                self.set(n - 1, last)
                return Int64(overlap)
        var end = start + length
        var i = n
        while i and self.at(i - 1).end >= start:
            i -= 1
        var j = i
        var overlap = False
        while j < n and self.at(j).start <= end:
            var prev = self.at(j)
            overlap |= prev.start < end and start < prev.end
            start = min(start, prev.start)
            end = max(end, prev.end)
            j += 1
        self.replace(i, j, Interval(start, end))
        return Int64(overlap)


struct History(Copyable, Ranges):
    var ranges: List[Interval]

    def __init__(out self):
        self.ranges = []

    def count(self) -> Int:
        return len(self.ranges)

    def at(self, i: Int) -> Interval:
        return self.ranges[i]

    def set(mut self, i: Int, x: Interval):
        self.ranges[i] = x

    def replace(mut self, i: Int, stop: Int, x: Interval):
        for _ in range(i, stop):
            _ = self.ranges.pop(i)
        self.ranges.insert(i, x)
        if len(self.ranges) > MAX_INTERVALS:
            _ = self.ranges.pop(0)


@fieldwise_init
struct Scratch(Copyable, Ranges):
    # SAFETY: both directions share one interval per packet. They grow from
    # opposite ends. A rotated direction has already occupied all its slots.
    # Only observations on that side can increase its physical extent.
    var ptr: MutPointer[Interval, MutUntrackedOrigin]
    var step: Int
    var n: Int
    var head: Int

    def count(self) -> Int:
        return self.n

    @inline(.always)
    def _offset(self, i: Int) -> Int:
        return ((self.head + i) & (MAX_INTERVALS - 1)) * self.step

    def at(self, i: Int) -> Interval:
        return self.ptr.unsafe_offset(self._offset(i))[]

    def set(mut self, i: Int, x: Interval):
        self.ptr.unsafe_offset(self._offset(i))[] = x

    def replace(mut self, i: Int, stop: Int, x: Interval):
        var pos = i
        if stop == i:
            if self.n == MAX_INTERVALS:
                if not i:
                    return
                if i == self.n:
                    # Append and drop the oldest interval in one store.
                    self.set(0, x)
                    self.head = (self.head + 1) & (MAX_INTERVALS - 1)
                    return
                for j in range(1, i):
                    self.set(j - 1, self.at(j))
                pos -= 1
            else:
                var j = self.n
                while j > i:
                    self.set(j, self.at(j - 1))
                    j -= 1
                self.n += 1
        else:
            for j in range(stop, self.n):
                self.set(i + 1 + j - stop, self.at(j))
            self.n -= stop - i - 1
        self.set(pos, x)
