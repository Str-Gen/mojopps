"""Time complete tiled flow transactions on predecoded device records.

This diagnostic expects an input with one emitted row per distinct key.
It includes grouping, persistent-state updates, scans and final exports to
device memory. It deliberately omits host publication and serialization.
Use a full CLI comparison to verify the exported values separately.
"""

from std.sys import argv, size_of
from std.time import perf_counter
from backend import GPU, DecodePolicy, GPU_FP64
from capture import MAX_SNAP, Tick
from device import RecordSet, Runs
from features import Detailed
from flywheel import FileWindows
from ingest import Fragment, ReadPlan
from ledger import Layout, Ledger
from packet import Packet
from profile import Stages
from session import Policy


def main() raises:
    comptime assert GPU_FP64
    var args = argv()
    if len(args) != 8:
        raise Error(
            "Usage: persistent CAPTURE RECORDS KEYS TILE_RECORDS WORKERS"
            " REPEATS captured|wire"
        )
    var n = Int(args[2])
    var keys = Int(args[3])
    var tile = Int(args[4])
    var workers = Int(args[5])
    var repeats = Int(args[6])
    if not (
        1 <= keys <= 1 << 26
        and 1 <= n <= 1 << 30
        and 1 <= tile <= 1 << 28
        and 1 <= workers <= 256
        and 1 <= repeats <= 1000
        and (args[7] == "wire" or args[7] == "captured")
    ):
        raise Error("Invalid input shape or policy")
    var gpu = GPU(1, "auto")
    var ctx = gpu.ctx.copy()
    var file = FileWindows(
        String(args[1]),
        method="pread",
        window_bytes=24 << 20,
        lookahead=MAX_SNAP + 24,
        readers=workers,
    )
    file.attach(ctx)
    var (free, _) = ctx.get_memory_info()
    var budget = Int(free) * 7 // 8
    var shape = Layout[Detailed](keys, False)
    comptime stride = size_of[Packet]()
    if not shape.fits(n * stride, min(n, tile), 1, budget - shape.fixed):
        raise Error("Insufficient workspace")
    var input = ReadPlan(
        n,
        budget,
        min(n, 524288),
        workers,
        60_000_000,
        False,
        args[7] == "wire",
        DecodePolicy("device"),
    )
    var chunk = Fragment(ctx, False)
    if (
        not chunk.read(gpu, file, input, 0, file.size)
        or chunk.truncated
        or chunk.staged
        or chunk.records != n
    ):
        raise Error("Expected a complete device-decoded capture")
    if not shape.fits(
        len(chunk.packets), min(n, tile), len(chunk.ticks), budget - shape.fixed
    ):
        raise Error("Insufficient workspace after decode")
    print(
        "records",
        n,
        "keys",
        keys,
        "tile",
        tile,
        "index",
        chunk.indexed,
        "ticks",
        len(chunk.ticks),
        "fixed_bytes",
        shape.fixed,
    )
    var policy = Policy(3601_000_000, 121_000_000, 0)
    for trial in range(1 + repeats):
        var stages = Stages(True)
        var initialized = perf_counter()
        var owner = Ledger[Detailed](ctx, shape)
        ctx.synchronize()
        var start = perf_counter()
        var t = 0
        var packets = 0
        for offset in range(0, n, tile):
            var end = min(offset + tile, n)
            var records = chunk.packets.create_sub_buffer[.uint8](
                offset * stride, (end - offset) * stride
            )
            # Rebase only the positions. Timestamps and event order remain
            # those of the original full-file pass, including skipped frames.
            var ticks = List[Tick]()
            while t < len(chunk.ticks) and chunk.ticks[t].index < end:
                var raw = chunk.ticks[t]
                ticks.append(Tick(raw.index - offset, raw.ts))
                t += 1
            var data = RecordSet(records.copy(), end - offset, Span(ticks))
            var groups = Runs(
                ctx, records, end - offset, 0, 1, shape.slots, stages
            )
            groups.finish(ctx, stages)
            if groups.spilled:
                raise Error("Unexpected host spill")
            packets += groups.packets
            owner.advance(
                ctx, groups, data, chunk.last, end == n, policy, stages
            )
            if owner.collect(ctx):
                raise Error("Rejected transaction")
        var elapsed = perf_counter() - start
        if packets != n or owner.known != keys or owner.emitted != keys:
            raise Error(
                "This benchmark requires all records and one emitted row per"
                " distinct key"
            )
        print(
            "trial",
            trial,
            "init_s",
            start - initialized,
            "seconds",
            elapsed,
            "Mpps",
            Float64(n) / 1e6 / elapsed,
        )
        stages.show()
