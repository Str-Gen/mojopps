"""Generate deterministic classic-pcap data in bounded parallel batches."""

from max.algorithm import parallelize
from std.bit import byte_swap, count_trailing_zeros
from std.ffi import external_call
from std.math import ceildiv, iota
from std.memory import unsafe_memset
from std.pathlib import Path
from std.sys import argv, simd_width_of, stderr, stdout
from std.time import perf_counter

comptime QUANTILES = 16384
comptime BATCH = 1 << 17
comptime TILE = 1024
comptime MODES = [
    StaticString("interleaved"),
    "churn",
    "tail",
    "elephant",
    "minimum",
    "mtu",
    "apps",
    "history",
    "bursts",
]


@inline(.always)
def mix(var x: UInt32) -> UInt32:
    x = (x ^ (x >> 16)) * 0x7FEB352D
    x = (x ^ (x >> 15)) * 0x846CA68B
    return x ^ (x >> 16)


@fieldwise_init
struct Plan(TrivialRegisterPassable):
    var n: Int
    var flows: Int
    var snap: Int
    var mode: Int
    var paired: Bool
    var seed: UInt32
    var payload: Int
    var hot: Int

    def position(self, i: Int) -> Tuple[Int, Int]:
        """Map a global ordinal to a key and the number of earlier visits."""
        var f = self.flows
        if self.mode == 1:
            # Consecutive lifetimes, remainder spread over the first keys.
            var width = self.n // f
            var extra = self.n % f
            var first = extra * (width + 1)
            if i < first:
                return i // (width + 1), i % (width + 1)
            return extra + (i - first) // width, (i - first) % width
        if self.mode == 2:
            # Half the records visit 90% of keys, a quarter visit 9%,
            # and two eighths visit 0.9% and 0.1%, respectively.
            var level = min(3, Int(count_trailing_zeros(UInt64(i + 1))))
            var finish = f // (
                1 if level
                == 0 else (10 if level == 1 else (100 if level == 2 else 1000))
            )
            var begin = finish // 10 if level < 3 else 0
            var j = (i >> (level + 1)) if level < 3 else i >> 3
            return begin + j % (finish - begin), j // (finish - begin)
        if self.hot:
            # Even and odd ordinals visit disjoint key sets. Keep the
            # per-key visit number independent of shard boundaries.
            var j = i // 2
            if i % 2 == 0:
                return j % self.hot, j // self.hot
            var cold = f - self.hot
            return self.hot + j % cold, j // cold
        if self.mode == 8:
            return (i // 8) % f, (i // (8 * f)) * 8 + i % 8
        return i % f, i // f


@fieldwise_init
struct Record(TrivialRegisterPassable):
    var key: UInt32
    var sequence: UInt32
    var ack: UInt32
    var wire: UInt16
    var cap: UInt16
    var proto: UInt8
    var reverse: Bool
    var v6: Bool
    var header: UInt8


def describe(plan: Plan, model: ImmSpan[UInt8, _], index: Int) -> Record:
    var (key, visit) = plan.position(index)
    var hash = mix(UInt32(key) + plan.seed)
    var category = Int(hash % 6)
    var back: UInt32 = 1 << 31
    var sizes = SIMD[DType.uint32, 2](64)
    if len(model):
        # SAFETY: the model has 12 words followed by 12 inverse CDFs.
        # The class is bounded even for a malformed probability table.
        var data = model.unsafe_ptr().unsafe_bitcast[UInt32]()
        category = 0
        comptime for k in range(5):
            category += Int(hash > data.unsafe_offset(k)[])
        if not plan.paired:
            back = data.unsafe_offset(category + 6)[]
        var quantiles = data.unsafe_offset(12).unsafe_bitcast[UInt16]()
        comptime for d in range(2):
            var q = Int(mix(hash ^ UInt32(0x1234ABCD + d)) % QUANTILES)
            var slot = (2 * category + d) * QUANTILES + q
            sizes[d] = UInt32(quantiles.unsafe_offset(slot)[])
    else:
        sizes[0] = 64 + mix(hash ^ 17) % 1451
        sizes[1] = 64 + mix(hash ^ 23) % 1451

    if plan.mode == 4:
        category = key % 3
        sizes = SIMD[DType.uint32, 2](64)
    elif plan.mode == 5:
        sizes = SIMD[DType.uint32, 2](1514)
    elif plan.mode == 6 or plan.mode == 7:
        category = 3 * (key % 2)
        sizes = SIMD[DType.uint32, 2](256)
        back = 1 << 31
    var tcp = category % 3 == 0
    var v6 = category >= 3
    var proto = 6 if tcp else (17 if category % 3 == 1 else (58 if v6 else 1))
    var header = 14 + (40 if v6 else 20) + (20 if tcp else 8)
    comptime for d in range(2):
        sizes[d] = UInt32(min(16384, max(header, Int(sizes[d]))))
    # A phase accumulator allows closed-form per-direction visit counts.
    # Per key and direction the size is fixed, so sequence numbers can
    # track bytes exactly without sharing a mutable flow table.
    var phase = UInt64(0 if plan.mode == 6 else mix(hash ^ 0x71551E))
    # Split the visit into base-2^32 digits. The carry need not fit a
    # single word for very long flows. Keep the low phase separately so
    # adding the next increment cannot wrap the full product.
    var ticks = UInt64(UInt32(visit)) * UInt64(back) + phase
    var previous = (visit >> 32) * Int(back) + Int(ticks >> 32)
    var reverse = UInt64(UInt32(ticks)) + UInt64(back) >= (1 << 32)
    var forward = visit - previous
    var sent = previous if reverse else forward
    var received = forward if reverse else previous
    var wire = Int(sizes[Int(reverse)])
    var cap = wire if not plan.snap else (
        header if plan.snap == -1 else min(plan.snap, wire)
    )
    if plan.mode == 7 and sent % 11 == 10:
        sent -= 1
    var seq = UInt32(0xFFFFF000) + UInt32(sent * (wire - header))
    var other = Int(sizes[Int(not reverse)])
    var ack = UInt32(0xFFFFF000) + UInt32(received * (other - header))
    return Record(
        UInt32(key),
        seq,
        ack,
        UInt16(wire),
        UInt16(cap),
        UInt8(proto),
        reverse,
        v6,
        UInt8(header),
    )


@inline(.always)
def store[dt: DType](p: MutPointer[UInt8, _], index: Int, x: Scalar[dt]):
    p.unsafe_offset(index).unsafe_bitcast[Scalar[dt]]().unsafe_store[
        alignment=1
    ](x)


@inline(.always)
def _random[
    lanes: Int
](var x: SIMD[DType.uint64, lanes]) -> SIMD[DType.uint64, lanes]:
    # SplitMix64. This is reproducible synthetic data, with no security use.
    x *= UInt64(0x9E3779B97F4A7C15)
    x = (x ^ (x >> 30)) * UInt64(0xBF58476D1CE4E5B9)
    x = (x ^ (x >> 27)) * UInt64(0x94D049BB133111EB)
    return x ^ (x >> 31)


def random_payload(
    data: MutPointer[UInt8, _], size: Int, index: Int, seed: UInt32
):
    """Reserve 2,048 words per record, independent of snap length and scheduling.
    """
    comptime lanes = simd_width_of[DType.uint64]()
    var first = UInt64(index) * 2048 + UInt64(seed) + 1
    var i = 0
    # SAFETY: emit reserved exactly size bytes here. Record boundaries
    # are byte aligned. A short tail never overwrites the next record.
    while i + 8 * lanes <= size:
        var values = _random(iota[DType.uint64, lanes](first + UInt64(i // 8)))
        data.unsafe_offset(i).unsafe_bitcast[UInt64]().unsafe_store[
            width=lanes, alignment=1
        ](values)
        i += 8 * lanes
    while i < size:
        var word = _random[1](first + UInt64(i // 8))
        var width = min(size - i, 8)
        for b in range(width):
            data.unsafe_offset(i + b)[] = UInt8(word >> UInt64(8 * b))
        i += width


def emit(
    p: MutPointer[UInt8, _],
    r: Record,
    index: Int,
    plan: Plan,
):
    # SAFETY: the caller has reserved exactly 16 + cap bytes in this
    # worker's range. Build even a truncated header in a full-size array.
    var time = index // 10
    if plan.mode == 8:
        time = (index // 65536) * 2_000_000 + index % 65536
    store(p, 0, UInt32(1_700_000_000 + time // 1_000_000))
    store(p, 4, UInt32(time % 1_000_000))
    store(p, 8, UInt32(r.cap))
    store(p, 12, UInt32(r.wire))
    var bytes = Array[UInt8, 74](fill=0)
    var h = bytes.unsafe_ptr()
    var ip = 14
    var transport = ip + (40 if r.v6 else 20)
    var client = UInt32(0x0A000000) + r.key
    var server = UInt32(0xC0000201)
    var src = server if r.reverse else client
    var dst = client if r.reverse else server
    var length = Int(r.wire)
    if r.v6:
        store(h, 12, byte_swap(UInt16(0x86DD)))
        bytes[ip] = 0x60
        store(h, ip + 4, byte_swap(UInt16(length - transport)))
        bytes[ip + 6] = r.proto
        bytes[ip + 7] = 64
        store(h, ip + 8, byte_swap(UInt32(0x20010DB8)))
        store(h, ip + 20, byte_swap(src))
        store(h, ip + 24, byte_swap(UInt32(0x20010DB8)))
        store(h, ip + 36, byte_swap(dst))
    else:
        store(h, 12, byte_swap(UInt16(0x0800)))
        bytes[ip] = 0x45
        store(h, ip + 2, byte_swap(UInt16(length - ip)))
        bytes[ip + 8] = 64
        bytes[ip + 9] = r.proto
        store(h, ip + 12, byte_swap(src))
        store(h, ip + 16, byte_swap(dst))

    var ftp = plan.mode == 6 and (r.key & 2) != 0
    if r.proto == 6 or r.proto == 17:
        var ephemeral = UInt16(1024 + r.key % 60000)
        var port = UInt16(443 if r.proto == 6 else 53)
        if plan.mode == 6:
            port = 21 if ftp else 80
        store(h, transport, byte_swap(port if r.reverse else ephemeral))
        store(h, transport + 2, byte_swap(ephemeral if r.reverse else port))
        if r.proto == 6:
            store(h, transport + 4, byte_swap(r.sequence))
            store(h, transport + 8, byte_swap(r.ack))
            bytes[transport + 12] = 80
            bytes[transport + 13] = 24 if length > Int(r.header) else 16
            store(h, transport + 14, byte_swap(UInt16(16384)))
        else:
            store(h, transport + 4, byte_swap(UInt16(length - transport)))
    elif r.v6:
        bytes[transport] = 129 if r.reverse else 128
    else:
        bytes[transport] = 0 if r.reverse else 8

    var copied = min(Int(r.cap), Int(r.header))
    var frame = p.unsafe_offset(16)
    for i in range(copied):
        frame.unsafe_offset(i)[] = bytes[i]
    var payload = Int(r.cap) - copied
    if payload:
        var data = frame.unsafe_offset(copied)
        if plan.payload == 2:
            random_payload(data, payload, index, plan.seed)
            return
        unsafe_memset(data, UInt8(0 if plan.payload == 1 else 0xA5), payload)
        if plan.mode == 6:
            # Model complete messages. Undeclared padding after a response
            # would become a malformed prefix of the next message.
            var full = Int(r.wire) - Int(r.header)
            var message: StaticString
            if ftp:
                message = (
                    "230 Login successful " if r.reverse else "USER demo\r\nPASS demo\r\nNOOP "
                )
                unsafe_memset(data, 120, payload)
                if payload >= full - 1:
                    data.unsafe_offset(full - 2)[] = 13
                if payload == full:
                    data.unsafe_offset(full - 1)[] = 10
            else:
                message = (
                    "HTTP/1.1 200 OK\r\nContent-Length: 000\r\n\r\n" if r.reverse else "POST / HTTP/1.1\r\nHost: example.test\r\nContent-Length: 000\r\n\r\n"
                )
            var size = len(message.as_bytes())
            for i in range(min(payload, size)):
                data.unsafe_offset(i)[] = message.as_bytes()[i]
            if not ftp:
                var body = full - size
                debug_assert(0 < body < 1000)
                for i in range(3):
                    var pos = size - 5 - i
                    if pos < payload:
                        data.unsafe_offset(pos)[] = UInt8(48 + body % 10)
                    body //= 10


def write_all(data: ImmSpan[UInt8, _]) raises:
    var offset = 0
    while offset < len(data):
        var n = external_call["write", Int](
            Int32(1),
            data.unsafe_ptr().unsafe_offset(offset),
            len(data) - offset,
        )
        if n <= 0:
            raise Error("Could not write complete pcap")
        offset += n


def generate(
    plan: Plan, model: ImmSpan[UInt8, _], workers: Int, first: Int, stop: Int
) raises:
    var start = perf_counter()
    var global_header = List[UInt8](length=24, fill=0)
    var p = global_header.unsafe_ptr()
    store(p, 0, UInt32(0xA1B2C3D4))
    store(p, 4, UInt16(2))
    store(p, 6, UInt16(4))
    store(p, 16, UInt32(plan.snap if plan.snap > 0 else 65535))
    store(p, 20, UInt32(1))
    write_all(Span(global_header))
    var original = 0
    var file = 24
    var records_written = stop - first
    var rows = List[Record](unsafe_uninit_length=min(BATCH, records_written))
    var offsets = List[Int](unsafe_uninit_length=BATCH // TILE)
    var lengths = List[Int](unsafe_uninit_length=BATCH // TILE)
    var buf = List[UInt8]()
    for base in range(first, stop, BATCH):
        var count = min(BATCH, stop - base)
        var tiles = ceildiv(count, TILE)
        var records = rows.unsafe_ptr()
        var starts = offsets.unsafe_ptr()
        var wires = lengths.unsafe_ptr()

        def size(t: Int) {imm}:
            var n = 0
            var wire = 0
            for i in range(t * TILE, min((t + 1) * TILE, count)):
                var r = describe(plan, model, base + i)
                records.unsafe_offset(i)[] = r
                n += 16 + Int(r.cap)
                wire += Int(r.wire)
            starts.unsafe_offset(t)[] = n
            wires.unsafe_offset(t)[] = wire

        parallelize(size, tiles, min(workers, tiles))
        var bytes = 0
        for t in range(tiles):
            var width = offsets[t]
            offsets[t] = bytes
            bytes += width
            original += lengths[t]
        buf.resize(unsafe_uninit_length=bytes)
        var dst = buf.unsafe_ptr()

        def pack(t: Int) {imm}:
            # SAFETY: each tile writes to a disjoint prefix-sum range.
            # Both parallel calls join before any list can resize.
            var cursor = dst.unsafe_offset(starts.unsafe_offset(t)[])
            for i in range(t * TILE, min((t + 1) * TILE, count)):
                var r = records.unsafe_offset(i)[]
                emit(cursor, r, base + i, plan)
                cursor = cursor.unsafe_offset(16 + Int(r.cap))

        parallelize(pack, tiles, min(workers, tiles))
        write_all(Span(buf))
        file += bytes
    print(
        "records",
        records_written,
        "original",
        original,
        "captured",
        file - 24 - 16 * records_written,
        "file",
        file,
        "seconds",
        perf_counter() - start,
        file=stderr,
    )


def main() raises:
    var args = argv()
    if not 9 <= len(args) <= 12 or stdout.isatty():
        raise Error(
            "traffic MODEL|- RECORDS FLOWS SNAP MODE paired|sampled SEED"
            " WORKERS [FIRST STOP] [fill|zero|random] > file.pcap"
        )
    var n = Int(args[2])
    var flows = Int(args[3])
    var snap = Int(args[4])
    var mode = -1
    comptime for k in range(len(MODES)):
        if args[5] == comptime (MODES[k]):
            mode = k
    var hot = Int(mode == 3)
    if args[5].startswith("elephant-") or args[5].startswith("history-"):
        mode = 3 if args[5].startswith("elephant-") else 7
        hot = Int(args[5].split("-", maxsplit=1)[1])
        if not 0 < hot < flows:
            raise Error(
                "Choose fewer hot keys than total keys and at least one"
            )
    var paired = args[6] == "paired"
    var seed = Int(args[7])
    var workers = Int(args[8])
    var first = Int(args[9]) if len(args) >= 11 else 0
    var stop = Int(args[10]) if len(args) >= 11 else n
    var payload = 0
    if len(args) == 10 or len(args) == 12:
        var pattern = args[len(args) - 1]
        if pattern == "zero":
            payload = 1
        elif pattern == "random":
            payload = 2
        elif pattern != "fill":
            raise Error("Expected fill, zero or random payload")
        if mode == 6 and payload:
            raise Error("The apps family supplies its own messages")
    # In the fastest simulated clock (bursts), a new two-second epoch
    # starts every 65,536 packets. Bound pcap seconds and all byte totals.
    comptime epochs = (0xFFFFFFFF - 1_700_000_000) // 2 + 1
    if not (
        0 <= first < stop <= n <= epochs * 65536
        and 0 < flows <= min(n, 1 << 24)
        and -1 <= snap <= 65535
        and mode >= 0
        and (paired or args[6] == "sampled")
        and 0 <= seed <= 0xFFFFFFFF
        and 1 <= workers <= 256
    ):
        raise Error("Invalid traffic dimensions, direction or mode")
    if (mode == 2 and flows < 1000) or (mode == 3 and flows < 2):
        raise Error(
            "Tail needs at least 1000 keys and elephant needs at least two"
        )
    var model = List[UInt8]()
    if args[1] != "-":
        model = Path(args[1]).read_bytes()
        if len(model) != 48 + 24 * QUANTILES:
            raise Error("Invalid size for traffic model")
    generate(
        Plan(n, flows, snap, mode, paired, UInt32(seed), payload, hot),
        Span(model),
        workers,
        first,
        stop,
    )
