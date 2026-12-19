"""Frame a bounded window without copying payloads or retaining file offsets."""

from std.bit import byte_swap
from schedule import distribute
from flywheel import FileWindows

comptime MAX_SNAP = 262144
comptime MAX_WINDOW = 512 * 1024 * 1024
comptime SECTION = 0x0A0D0D0A


@inline(.always)
def word[
    dt: DType = .uint32
](p: ImmPointer[UInt8, _], offset: Int, big: Bool = True) -> Scalar[dt]:
    # SAFETY: callers check the whole header before reading any field.
    # Capture and network headers are byte-aligned, even on the GPU.
    var x = (
        p.unsafe_offset(offset)
        .unsafe_bitcast[Scalar[dt]]()
        .unsafe_load[alignment=1]()
    )
    return byte_swap(x) if big else x


# MAX_SNAP fits in 19 bits. Keep the 16-byte batch ABI and carry only
# how to find the original length in the validated record header.
comptime _WIRE = UInt32(1 << 31)
comptime _BIG = UInt32(1 << 30)
comptime _MODIFIED = UInt32(1 << 29)


@fieldwise_init
struct Frame(TrivialRegisterPassable):
    var ts: Int64
    var offset: UInt32
    var extent: UInt32

    def captured(self) -> UInt32:
        """Only this length may bound packet memory accesses."""
        return self.extent & 0x7FFFF

    def original(self, data: ImmPointer[UInt8, _]) -> Int:
        """Return the optional original length, never a buffer bound."""
        if not (self.extent & _WIRE):
            return 0
        # SAFETY: for both supported pcapng blocks and normal pcap the
        # original size immediately precedes the frame. Modified pcap
        # has eight more record header bytes following that field.
        var pos = Int(self.offset) - (12 if self.extent & _MODIFIED else 4)
        return Int(word(data, pos, (self.extent & _BIG) != 0))


@fieldwise_init
struct Tick(TrivialRegisterPassable):
    var index: Int
    var ts: Int64


def snap(n: UInt32) -> UInt32:
    return MAX_SNAP if n == 0 or n > MAX_SNAP else n


@fieldwise_init
struct Interface(TrivialRegisterPassable):
    var scale: UInt64
    var seconds: Int64

    def timestamp(self, units: UInt64) raises -> Int64:
        if self.seconds == 0 and units <= 8_210_266_876_799_999_999:
            if self.scale == 1_000_000:
                return Int64(units)
            if self.scale == 1_000_000_000:
                return Int64(units // 1000)
        var whole = units // self.scale
        var sec = Int128(whole) + Int128(self.seconds)
        if (
            whole > 0x7FFFFFFFFFFFFFFF
            or sec < -8334601228800
            or sec > 8210266876799
        ):
            raise Error("Timestamp outside UTC range")
        var frac = (
            UInt128(units % self.scale) * 1_000_000 // UInt128(self.scale)
        )
        return Int64(sec) * 1_000_000 + Int64(frac)


def plausible[
    records: Int = 2
](data: ImmPointer[UInt8, _], var pos: Int, size: Int) -> Bool:
    """Find a possible restart in classic little-endian microsecond data.

    Consecutive headers filter padding and payloads. Only exact agreement
    with the previous segment's end can establish a boundary.
    """
    for _ in range(records):
        if pos + 16 > size:
            return False
        var cap = word(data, pos + 8, False)
        var wire = word(data, pos + 12, False)
        if (
            not cap
            or cap > wire
            or wire > MAX_SNAP
            or word(data, pos + 4, False) >= 1_000_000
        ):
            return False
        pos += 16 + Int(cap)
        if pos == size:
            return True
    return True


struct Segment(Movable):
    """Speculative classic-pcap index for an independent byte range."""

    var frames: List[Frame]
    var start: Int
    var end: Int
    var latest: Int64

    def __init__(out self):
        self.frames = []
        self.start = 0
        self.end = 0
        self.latest = -9223372036854775807

    def scan(
        mut self,
        data: ImmPointer[UInt8, _],
        size: Int,
        begin: Int,
        stop: Int,
        limit: UInt32,
        flags: UInt32,
        budget: Int,
    ):
        self.frames.clear()
        self.latest = -9223372036854775807
        var pos = begin
        if pos:
            while (
                pos < stop
                and pos + 16 <= size
                and not plausible(data, pos, size)
            ):
                pos += 1
        self.start = pos
        while pos < stop and pos + 16 <= size and len(self.frames) < budget:
            var cap = word(data, pos + 8, False)
            var frac = word(data, pos + 4, False)
            var nxt = pos + 16 + Int(cap)
            if cap > MAX_SNAP or frac >= 1_000_000 or nxt > size:
                break
            var ts = Int64(word(data, pos, False)) * 1_000_000 + Int64(frac)
            self.latest = max(self.latest, ts)
            self.frames.append(
                Frame(ts, UInt32(pos + 16), min(limit, cap) | flags)
            )
            pos = nxt
        self.end = pos


struct Reader(Movable):
    var scratch: List[Segment]
    var pos: Int
    var ng: Bool
    var big: Bool
    var nano: Bool
    var header: Int
    var limit: UInt32
    var interfaces: List[Interface]
    var ticks: List[Tick]
    var next_scan: Int64
    var last: Int64
    var truncated: Bool
    var use_wire: Bool

    def length_flags(self) -> UInt32:
        if not self.use_wire:
            return 0
        return (
            _WIRE
            | (_BIG if self.big else 0)
            | (_MODIFIED if self.header == 24 else 0)
        )

    def __init__(
        out self,
        mut file: FileWindows,
        use_wire: Bool = False,
        *,
        resumed: Bool = False,
    ) raises:
        if file.size < 12:
            raise Error("Incomplete capture header")
        var n = min(file.size, 28)
        if resumed and file.method == "pread":
            # Preserve the selected range and its read-ahead slot.
            var header = Array[UInt8, 28](fill=0)
            file.read_into(0, Span(header)[:n])
            self = Self(Span(header)[:n], use_wire)
        else:
            file.select(0, minimum=n)
            self = Self(file.view(0)[:n], use_wire)

    def __init__(out self, header: ImmSpan[UInt8, _], use_wire: Bool) raises:
        self.use_wire = use_wire
        if len(header) < 12:
            raise Error("Incomplete capture header")
        # SAFETY: magic needs four bytes. Check the full header before snap length.
        var p = header.unsafe_ptr()
        var magic = word(p, 0)
        self.ng = magic == SECTION
        self.nano = magic == 0xA1B23C4D or magic == 0x4D3CB2A1
        self.big = (
            magic == 0xA1B2C3D4 or magic == 0xA1B23C4D or magic == 0xA1B2CD34
        )
        self.header = 24 if magic == 0x34CDB2A1 or magic == 0xA1B2CD34 else 16
        if not (
            self.big
            or self.ng
            or self.nano
            or magic == 0xD4C3B2A1
            or self.header == 24
        ):
            raise Error("Unknown capture magic")
        if len(header) < (28 if self.ng else 24):
            raise Error("Short capture header")
        self.pos = 0 if self.ng else 24
        self.limit = 0 if self.ng else snap(word(p, 16, self.big))
        self.scratch = []
        self.interfaces = []
        self.ticks = []
        self.next_scan = -9223372036854775807
        self.last = 0
        self.truncated = False

    def can_segment(self) -> Bool:
        return self.header == 16 and not (self.ng or self.nano or self.big)

    def _interface(mut self, p: ImmPointer[UInt8, _], end: Int) raises:
        if end < 16:
            raise Error("Short interface block")
        if self.limit == 0:
            self.limit = snap(word(p, 12, self.big))
        var iface = Interface(1_000_000, 0)
        var j = 16
        while j + 4 <= end:
            var code = word[.uint16](p, j, self.big)
            var size = Int(word[.uint16](p, j + 2, self.big))
            j += 4
            if j + size > end:
                raise Error("Invalid interface option")
            if code == 0:
                break
            if code == 9 and size == 1:
                var exp = Int(p.unsafe_offset(j)[])
                if exp >= 128 and exp < 192:
                    iface.scale = UInt64(1) << UInt64(exp - 128)
                elif exp <= 19:
                    iface.scale = 1
                    for _ in range(exp):
                        iface.scale *= 10
                else:
                    raise Error("Invalid timestamp resolution")
            elif code == 14 and size == 8:
                iface.seconds = word[.int64](p, j, self.big)
            j += (size + 3) & ~3
        self.interfaces.append(iface)

    def _block_size(self, p: ImmPointer[UInt8, _]) -> Int:
        # A new section can switch endianness at any window boundary.
        var big = (word(p, 8) == 0x1A2B3C4D) if word(
            p, 0
        ) == SECTION else self.big
        return Int(word(p, 4, big))

    def _block(
        mut self, p: ImmPointer[UInt8, _], start: Int, remaining: Int
    ) raises -> Optional[Frame]:
        if remaining < 12:
            self.truncated = True
            return None
        var section = word(p, 0) == SECTION
        if section:
            var bom = word(p, 8)
            if bom != 0x1A2B3C4D and bom != 0x4D3C2B1A:
                raise Error("Invalid section byte order")
            self.big = bom == 0x1A2B3C4D
        var kind = word(p, 0, self.big)
        var n = Int(word(p, 4, self.big))
        if n < 12 or n % 4 or (section and n < 28):
            raise Error("Invalid block length")
        if n > remaining:
            if self.pos == 0:
                raise Error("Incomplete section")
            self.truncated = True
            return None
        if word(p, n - 4, self.big) != UInt32(n):
            raise Error("Block lengths disagree")
        self.pos += n
        if section:
            self.interfaces.clear()
        elif kind == 1:
            self._interface(p, n - 4)
        elif kind == 2:
            raise Error("Obsolete pcapng Packet Block")
        elif kind == 6 or kind == 3:
            var h = 28 if kind == 6 else 12
            if n < h + 4:
                raise Error("Short packet block")
            var idx = 0
            var units: UInt64 = 0
            var length = word(p, 8, self.big)
            if kind == 6:
                idx = Int(length)
                units = (UInt64(word(p, 12, self.big)) << 32) | UInt64(
                    word(p, 16, self.big)
                )
                length = word(p, 20, self.big)
                if Int(length) > n - h - 4:
                    raise Error("Packet crosses block boundary")
            if idx >= len(self.interfaces):
                raise Error("Unknown capture interface")
            var t = self.interfaces[idx].timestamp(units)
            return Frame(
                t,
                UInt32(start + h),
                min(self.limit, min(length, UInt32(n - h - 4)))
                | self.length_flags(),
            )
        return None

    def _index(
        mut self,
        data: ImmPointer[UInt8, _],
        remaining: Int,
        window: Int,
        mut frames: List[Frame],
        capacity: Int,
        interval: Int64,
        workers: Int,
    ) -> Bool:
        # Parallelize the dependent length walk. A 64-record sample only
        # sizes work units. It is never trusted for offsets or timestamps.
        var span = 0
        for _ in range(64):
            if span + 16 > remaining:
                return False
            span += 16 + Int(word(data, span + 8, False))
        span = min(min(MAX_WINDOW, window), capacity * span // 56)
        var count = min(workers * 3, min(span // 65536, capacity // 1024))
        if count < 2:
            return False
        while len(self.scratch) < count:
            self.scratch.append(Segment())
        var parts = self.scratch.unsafe_ptr()
        var limit = self.limit
        var flags = self.length_flags()
        var budget = 4 * capacity // count

        def build(i: Int) {imm}:
            # SAFETY: the segment array cannot grow during dispatch.
            # Worker i writes only segment i. All reads are file-bounded.
            parts.unsafe_offset(i)[].scan(
                data,
                remaining,
                i * span // count,
                (i + 1) * span // count,
                limit,
                flags,
                budget,
            )

        distribute(build, count, min(count, workers))
        var consumed = 0
        for i in range(count):
            ref seg = self.scratch[i]
            if seg.start != consumed or not len(seg.frames):
                break
            var n = min(len(seg.frames), capacity - len(frames))
            if seg.latest >= self.next_scan:
                for j in range(n):
                    var ts = seg.frames[j].ts
                    if ts >= self.next_scan:
                        self.ticks.append(Tick(len(frames) + j, ts))
                        self.next_scan = ts + interval
            frames.extend(Span(seg.frames)[:n])
            consumed = seg.end
            if len(frames) == capacity:
                if n < len(seg.frames):
                    consumed = Int(seg.frames[n].offset) - 16
                break
        if not consumed:
            return False
        self.pos += consumed
        self.last = frames[len(frames) - 1].ts
        return True

    def fill(
        mut self,
        mut file: FileWindows,
        mut frames: List[Frame],
        capacity: Int,
        interval: Int64,
        workers: Int,
    ) raises:
        frames.clear()
        self.ticks.clear()
        var base = self.pos
        var size = file.size
        # SAFETY: fill is entered only when pos < size. Each iteration
        # checks the remaining bytes before reading the record header.
        file.select(base, minimum=min(size - base, 12))
        if self.ng and size - base >= 12:
            var required = self._block_size(file.view(base).unsafe_ptr())
            if required <= size - base and required > len(file.view(base)):
                file.select(base, minimum=required)
        var raw = file.view(base)
        var data = raw.unsafe_ptr()
        var end = base + len(raw)
        if (
            workers > 1
            and capacity >= 2048
            and file.limit - base >= 131072
            and self.can_segment()
        ):
            if self._index(
                data,
                len(raw),
                file.limit - base,
                frames,
                capacity,
                interval,
                workers,
            ):
                return
        while self.pos < file.limit and len(frames) < capacity:
            var start = self.pos - base
            if start >= MAX_WINDOW:
                break
            var p = data.unsafe_offset(start)
            var remaining = end - self.pos
            var f: Frame
            if self.ng:
                # Defer a block larger than our lookahead to the next
                # window. The first block in a window can be mapped alone.
                if end < size:
                    if remaining < 12:
                        break
                    var block = self._block_size(p)
                    if remaining < block and block <= size - self.pos:
                        break
                var packet = self._block(p, start, remaining)
                if self.truncated:
                    break
                guard case .some(frame) = packet else:
                    continue
                f = frame
            else:
                if remaining < 12:
                    self.truncated = True
                    break
                var length = word(p, 8, self.big)
                if length > MAX_SNAP:
                    raise Error("Invalid captured length")
                if remaining < self.header + Int(length):
                    self.truncated = True
                    break
                var fraction = word(p, 4, self.big)
                if self.nano:
                    fraction //= 1000
                if fraction >= 1_000_000:
                    raise Error("Invalid timestamp fraction")
                var ts = Int64(word(p, 0, self.big)) * 1_000_000 + Int64(
                    fraction
                )
                f = Frame(
                    ts,
                    UInt32(start + self.header),
                    min(self.limit, length) | self.length_flags(),
                )
                self.pos += self.header + Int(length)
            self.last = f.ts
            if f.ts >= self.next_scan:
                self.ticks.append(Tick(len(frames), f.ts))
                self.next_scan = f.ts + interval
            frames.append(f)
