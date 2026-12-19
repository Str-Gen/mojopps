"""Validate and time verified index + device decode on a cached pcap window."""

from std.sys import argv, size_of
from std.time import perf_counter
from max.gpu.host import DeviceContext
from backend import CPU
from capture import Frame, Reader, Tick, MAX_SNAP
from packet import Packet
from framing import IndexScratch, try_window
from profile import Stages
from flywheel import FileWindows


def main() raises:
    var args = argv()
    if len(args) != 6:
        raise Error("Usage: index PATH MIB ITERATIONS TRIALS WINDOWS")
    var mib = Int(args[2])
    var steps = Int(args[3])
    var repeats = Int(args[4])
    var windows = Int(args[5])
    if not (
        1 <= mib <= 64
        and 1 <= steps <= 8192
        and 1 <= repeats <= 100
        and 1 <= windows <= 128
    ):
        raise Error("Invalid shape")
    var ctx = DeviceContext()
    var file = FileWindows(
        String(args[1]),
        method="pread",
        window_bytes=mib << 20,
        lookahead=MAX_SNAP + 24,
        readers=4,
    )
    file.attach(ctx)
    if file.transfer_kind() != "pinned":
        raise Error("Requires reusable pinned staging")
    var ref_reader = Reader(file, True)
    var reader = Reader(file, True)
    if not ref_reader.can_segment():
        raise Error("Requires classic little-endian microsecond pcap")
    comptime interval: Int64 = 60_000_000
    comptime stride = size_of[Packet]()
    var capacity = (mib << 20) // 16 + 1
    var buffer = ctx.enqueue_create_buffer[.uint8](capacity * stride)
    var workspace = Optional[IndexScratch]()
    var frames = List[Frame]()
    var ticks = List[Tick]()
    var stages = Stages(False)
    for window in range(windows):
        var base = ref_reader.pos
        if base >= file.size:
            raise Error("Missing requested window")
        var threshold = ref_reader.next_scan
        ref_reader.fill(file, frames, capacity, interval, 1)
        if not len(frames) or ref_reader.pos < file.limit:
            raise Error("Reference did not fill this window")
        var expected = List[Packet](unsafe_uninit_length=len(frames))
        CPU().run[False](file, base, frames, expected, 4)
        file.prefetch(base)
        file.synchronize()
        for trial in range(1 + repeats):
            var start = perf_counter()
            for _ in range(steps):
                reader.pos = base
                reader.last = 0
                reader.next_scan = threshold
                ticks.clear()
                var count = try_window(
                    ctx,
                    file,
                    reader,
                    buffer,
                    capacity,
                    0,
                    interval,
                    ticks,
                    stages,
                    workspace,
                )
                if not count:
                    print("fallback", window, "records", len(frames))
                    return
                if (
                    count != len(frames)
                    or len(ticks) != len(ref_reader.ticks)
                    or reader.pos != ref_reader.pos
                    or reader.last != ref_reader.last
                    or reader.next_scan != ref_reader.next_scan
                ):
                    raise Error("Window state mismatch")
            var elapsed = perf_counter() - start
            if trial == 0 or trial == repeats:
                for i in range(len(ticks)):
                    if (
                        ticks[i].index != ref_reader.ticks[i].index
                        or ticks[i].ts != ref_reader.ticks[i].ts
                    ):
                        raise Error("Clock event mismatch")
                var bytes = len(frames) * stride
                var got = List[UInt8](unsafe_uninit_length=bytes)
                try:
                    ctx.enqueue_copy(
                        got.unsafe_ptr(),
                        buffer.create_sub_buffer[.uint8](0, bytes),
                    )
                finally:
                    ctx.synchronize()
                var ref_data = expected.unsafe_ptr().unsafe_bitcast[UInt8]()
                for i in range(bytes):
                    if got[i] != ref_data.unsafe_offset(i)[]:
                        raise Error(String("Packet mismatch at byte ", i))
            print(
                "window",
                window,
                "trial",
                trial,
                "records",
                len(frames),
                "ticks",
                len(ticks),
                "us",
                elapsed * 1e6 / Float64(steps),
                "Mpps",
                Float64(len(frames) * steps) / 1e6 / elapsed,
            )
