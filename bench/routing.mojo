"""Check stable ownership and both clocks, then time routing predecoded records."""

from std.sys import argv, size_of
from std.time import perf_counter
from max.gpu.host import DeviceContext
from backend import GPU, DecodePolicy
from capture import MAX_SNAP
from exchange import Buffer
from flywheel import FileWindows
from ingest import Fragment, ReadPlan, read_pair
from options import Report
from packet import Packet
from partition import Split
from tiled import _route

comptime STRIDE = size_of[Packet]()
comptime BATCH = 1 << 16


def fetch(
    ctx: DeviceContext[],
    storage: Buffer,
    start: Int,
    n: Int,
    mut dst: List[Packet],
) raises:
    if n < 0 or n > BATCH or start < 0 or start > len(storage) // STRIDE - n:
        raise Error("Incomplete owner")
    if not (ctx.copy().into_unknown_target() == storage.context_unknown()):
        raise Error("Owner stream mismatch")
    dst.resize(unsafe_uninit_length=n)
    if n == 0:
        return
    var part = storage.create_sub_buffer[.uint8](start * STRIDE, n * STRIDE)
    try:
        ctx.enqueue_copy(dst.unsafe_ptr().unsafe_bitcast[UInt8](), part)
    except e:
        try:
            ctx.synchronize()
        except:
            pass
        raise e^
    ctx.synchronize()


def check_range(
    ctx: DeviceContext[],
    storage: Buffer,
    start: Int,
    expected: List[Packet],
    mut tmp: List[Packet],
) raises:
    comptime assert STRIDE == 64
    fetch(ctx, storage, start, len(expected), tmp)
    for i in range(len(expected)):
        # Both spans contain exactly n plain 64-byte records. Compare
        # even the fields that might not survive the feature projection.
        var a = (
            expected.unsafe_ptr()
            .unsafe_offset(i)
            .unsafe_bitcast[UInt64]()
            .unsafe_load[width=8, alignment=1]()
        )
        var b = (
            tmp.unsafe_ptr()
            .unsafe_offset(i)
            .unsafe_bitcast[UInt64]()
            .unsafe_load[width=8, alignment=1]()
        )
        if a != b:
            raise Error(
                "Packet contents or order changed at owner offset "
                + String(start + i)
            )


def verify(gpu: GPU, x: Buffer, y: Buffer, result: Split, scan: Int64) raises:
    ref ctx = gpu.ctx
    ref other = gpu.partner.value().ctx
    var n0 = 0
    var n1 = 0
    var next_scan = Int64.min + 1
    var t = 0
    var sent = 0
    var src = List[Packet](capacity=BATCH)
    var tmp = List[Packet](capacity=BATCH)
    var left = List[Packet](capacity=BATCH)
    var right = List[Packet](capacity=BATCH)
    for j in range(2):
        var n = len(x if not j else y) // STRIDE
        for start in range(0, n, BATCH):
            var count = min(BATCH, n - start)
            if j:
                fetch(other, y, start, count, src)
            else:
                fetch(ctx, x, start, count, src)
            left.clear()
            right.clear()
            for p in src:
                if p.ts >= next_scan:
                    if t >= len(result.first_ticks) or t >= len(
                        result.second_ticks
                    ):
                        raise Error("Missing scan")
                    var a = result.first_ticks[t]
                    var b = result.second_ticks[t]
                    if (
                        a.ts != p.ts
                        or b.ts != p.ts
                        or a.index != n0 + len(left)
                        or b.index != n1 + len(right)
                    ):
                        raise Error("Clock differs at scan " + String(t))
                    next_scan = p.ts + scan
                    t += 1
                if p.kind and p.fingerprint() >> 31:
                    right.append(p)
                    sent += 1 - j
                else:
                    left.append(p)
                    sent += j
            check_range(ctx, result.first, n0, left, tmp)
            check_range(other, result.second, n1, right, tmp)
            n0 += len(left)
            n1 += len(right)
    if (
        n0 * STRIDE != len(result.first)
        or n1 * STRIDE != len(result.second)
        or t != len(result.first_ticks)
        or t != len(result.second_ticks)
        or sent * STRIDE != result.exchanged
    ):
        raise Error("Invalid routing totals")
    print(
        "verified",
        n0 + n1,
        "first",
        n0,
        "second",
        n1,
        "scans",
        t,
        "exchange",
        sent * STRIDE,
    )


def _join(a: DeviceContext[], b: DeviceContext[]) raises:
    try:
        a.synchronize()
    except e:
        try:
            b.synchronize()
        except:
            pass
        raise e^
    b.synchronize()


def main() raises:
    var args = argv()
    if len(args) != 6:
        raise Error("Usage: routing CAPTURE RECORDS peer|staged ROUNDS SCAN_US")
    var n = Int(args[2])
    var rounds = Int(args[4])
    var scan = Int64(Int(args[5]))
    if (
        n < 2
        or n > 1 << 28
        or rounds < 1
        or rounds > 200
        or scan < 1
        or scan > 1 << 50
        or not (args[3] == "peer" or args[3] == "staged")
    ):
        raise Error("Invalid routing controls")
    var gpu = GPU(2, String(args[3]))
    ref partner = gpu.partner.value()
    ref ctx = gpu.ctx
    ref other = partner.ctx
    comptime width = 24 << 20
    var first = FileWindows(
        String(args[1]),
        method="pread",
        window_bytes=width,
        lookahead=MAX_SNAP + 24,
        readers=32,
    )
    var second = FileWindows(
        String(args[1]),
        method="pread",
        window_bytes=width,
        lookahead=MAX_SNAP + 24,
        readers=32,
    )
    first.attach(ctx)
    second.attach(other)
    var mark = first.size // (2 * width) * width
    var a = Fragment(ctx, False)
    var b = Fragment(other, False)
    var budget = (
        Int(min(ctx.get_memory_info()[0], other.get_memory_info()[0])) * 7 // 8
    )
    var plan = ReadPlan(
        n, budget, 524288, 32, scan, False, True, DecodePolicy("device")
    )
    if (
        not read_pair(gpu, plan, first, second, mark, a, b, repair=True)
        or a.records + b.records != n
        or a.staged
        or b.staged
    ):
        raise Error("Expected two complete device ranges")
    # Retain exact inputs across in-place routes. Replay on the same
    # streams and fence both copies outside the measured interval.
    var raw0 = a.packets.create_sub_buffer[.uint8](0, a.records * STRIDE)
    var raw1 = b.packets.create_sub_buffer[.uint8](0, b.records * STRIDE)
    budget -= max(len(a.packets), len(b.packets))
    if budget < 5 * max(len(a.packets), len(b.packets)):
        raise Error("Insufficient replay room")
    a.packets = ctx.enqueue_create_buffer[.uint8](len(a.packets))
    b.packets = other.enqueue_create_buffer[.uint8](len(b.packets))
    var link = partner.channel()
    for k in range(2 + rounds):
        ctx.enqueue_copy(
            a.packets.create_sub_buffer[.uint8](0, len(raw0)), raw0
        )
        other.enqueue_copy(
            b.packets.create_sub_buffer[.uint8](0, len(raw1)), raw1
        )
        _join(ctx, other)
        b.ticks.clear()
        b.next_scan = Int64.max
        var report = Report()
        var start = perf_counter()
        var split = _route(gpu, link, a, b, budget, scan, report)
        _join(ctx, other)
        var elapsed = perf_counter() - start
        if not split:
            raise Error("Route rejected")
        ref result = split.value()
        var copied = (
            report.device.peer_bytes if partner.peer else report.device.staged_bytes
        )
        if (
            n * STRIDE != len(result.first) + len(result.second)
            or copied != result.exchanged
            or copied <= 0
            or partner.peer != (args[3] == "peer")
        ):
            raise Error("Mismatch in route or exchange")
        if not k or k == rounds + 1:
            verify(gpu, raw0, raw1, result, scan)
        if k:
            print(
                "trial",
                k - 1,
                "seconds",
                elapsed,
                "clock_s",
                report.clocks_s,
                "route_s",
                report.device.exchange_time,
                "bytes",
                copied,
                "peer",
                Int(partner.peer),
                "reuse",
                Int(result.reused),
                "footprint",
                result.footprint,
            )
