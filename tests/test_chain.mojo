"""Exercise the entire index transaction across a link block boundary."""

from std.math import ceildiv
from std.sys import size_of
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal, assert_true
from max.gpu.host import DeviceContext
from backend import CPU
from capture import Frame, Reader, Tick, MAX_SNAP, plausible
from flywheel import FileWindows
from framing import IndexScratch, try_window, THREADS, STEP
from packet import Packet
from profile import Stages

comptime _SPAN = STEP * (THREADS + 3)
comptime _N = _SPAN // 128
comptime _BAD = (THREADS - 1) * STEP


def _word(dst: MutSpan[UInt8, _], pos: Int, value: UInt32):
    comptime for j in range(4):
        dst[pos + j] = UInt8(value >> UInt32(8 * j))


def _write(path: String, traps: Int) raises:
    # Classic little-endian pcap, Ethernet link type and microsecond timestamps.
    var raw = List[UInt8](length=24 + _SPAN, fill=0xA7)
    _word(Span(raw), 0, 0xA1B2C3D4)
    _word(Span(raw), 4, 0x00040002)
    _word(Span(raw), 8, 0)
    _word(Span(raw), 12, 0)
    _word(Span(raw), 16, 65535)
    _word(Span(raw), 20, 1)
    var data = Span(raw)[24:]
    var pos = 0
    for i in range(_N):
        # The first record shifts every true internal boundary 64 bytes.
        var size = 192 if not i else 64 if i == _N - 1 else 128
        _word(data, pos, 1700000000)
        _word(data, pos + 4, UInt32(100 * (1 + i // 19) - Int(i % 19 != 0)))
        _word(data, pos + 8, UInt32(size - 16))
        _word(data, pos + 12, UInt32(size - 16))
        # Only skipped frames trigger scans. Other frames go backwards
        # by a microsecond and carry ordinary IPv4 UDP headers.
        if i % 19:
            var p = pos + 16
            data[p + 12] = 8
            data[p + 13] = 0
            data[p + 14] = 0x45
            data[p + 16] = 0
            data[p + 17] = UInt8(size - 30)
            data[p + 20] = 0
            data[p + 21] = 0
            data[p + 22] = 64
            data[p + 23] = 17
            data[p + 29] = UInt8(i)
            data[p + 38] = 0
            data[p + 39] = UInt8(size - 50)
        pos += size
    assert_equal(pos, _SPAN)
    # Insert two convincing records in the last 64 payload bytes of a
    # crossing frame. The first true header follows the pair exactly.
    for i in range(traps):
        var at = _BAD + i * STEP
        for j in [at, at + 32]:
            _word(data, j, 1700000010)
            _word(data, j + 4, 0)
            _word(data, j + 8, 16)
            _word(data, j + 12, 16)
        assert_true(plausible(data.unsafe_ptr(), at, _SPAN))
    with open(path, "w") as file:
        file.write_all(Span(raw))


def _attempt(
    ctx: DeviceContext[],
    path: String,
    traps: Int,
    short: Bool,
    mut scratch: Optional[IndexScratch],
) raises:
    comptime stride = size_of[Packet]()
    comptime used = 3
    comptime interval: Int64 = 100
    var file = FileWindows(
        path,
        method="pread",
        window_bytes=2 << 20,
        lookahead=MAX_SNAP + 24,
        readers=1,
    )
    file.attach(ctx)
    var reader = Reader(file, True)
    var reference = Reader(file, True)
    var base = reader.pos
    var threshold = reader.next_scan
    var frames = List[Frame]()
    reference.fill(file, frames, _N, interval, 1)
    assert_equal(len(frames), _N)
    assert_equal(len(reference.ticks), ceildiv(_N, 19))
    var packets = List[Packet](unsafe_uninit_length=_N)
    CPU().run[False](file, base, frames, packets, 1)
    for i in range(_N):
        assert_equal(packets[i].kind, UInt8(17 if i % 19 else 0))
    for j in range(len(reference.ticks)):
        assert_equal(reference.ticks[j].index, 19 * j)
    var ticks = List[Tick]()
    ticks.append(Tick(0, 7))
    var stages = Stages(False)
    var output = ctx.enqueue_create_buffer[.uint8]((used + _N + 1) * stride)
    var bytes = List[UInt8](unsafe_uninit_length=len(output))
    var count: Int
    try:
        output.enqueue_fill(173)
        count = try_window(
            ctx,
            file,
            reader,
            output,
            _N - Int(short),
            used,
            interval,
            ticks,
            stages,
            scratch,
        )
        ctx.enqueue_copy(bytes.unsafe_ptr(), output)
    finally:
        ctx.synchronize()
    # An isolated broken link can be repaired. The second adjacent
    # suspect cannot trust its predecessor, so the entire window fails.
    var accepted = not short and traps < 2
    assert_equal(count, _N if accepted else 0)
    assert_true(Bool(scratch))
    assert_equal(reader.pos, reference.pos if accepted else base)
    assert_equal(reader.last, reference.last if accepted else Int64(0))
    assert_equal(
        reader.next_scan, reference.next_scan if accepted else threshold
    )
    assert_equal(ticks[0].index, 0)
    assert_equal(ticks[0].ts, Int64(7))
    assert_equal(len(ticks), 1 + len(reference.ticks) if accepted else 1)
    for i in range(1, len(ticks)):
        assert_equal(ticks[i].index, used + reference.ticks[i - 1].index)
        assert_equal(ticks[i].ts, reference.ticks[i - 1].ts)
    # SAFETY: count is either zero or the full CPU reference length.
    var expected = packets.unsafe_ptr().unsafe_bitcast[UInt8]()
    for i in range(len(bytes)):
        var at = i - used * stride
        var value = (
            expected.unsafe_offset(at)[] if 0
            <= at
            < count * stride else UInt8(173)
        )
        if bytes[i] != value:
            raise Error(
                String(
                    "Changed byte ",
                    i,
                    " with ",
                    traps,
                    " traps and short=",
                    short,
                )
            )


def main() raises:
    var ctx = DeviceContext()
    var scratch = Optional[IndexScratch]()
    with TemporaryDirectory() as folder:
        var path = folder + "/traps.pcap"
        for traps in [0, 1, 2, 1]:
            _write(path, traps)
            for short in [True, False]:
                _attempt(ctx, path, traps, short, scratch)
    print("Eight complete framing transactions passed")
