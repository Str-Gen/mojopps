"""Time production grouping and aggregation over already decoded packets."""

from std.sys import argv, size_of
from std.time import perf_counter
from backend import GPU, DecodePolicy, GPU_FP64
from capture import MAX_SNAP
from device import (
    RecordSet,
    ReductionPlan,
    DeviceStats,
    consume,
    size_hint,
    workspace,
    per_record,
)
from export import Projection
from features import Detailed
from flywheel import FileWindows
from ingest import Fragment, ReadPlan
from packet import Packet
from parquet import Output
from partition import partition
from schema import BASIC, RUSTIFLOW, header
from session import Metrics, Policy, Totals


@fieldwise_init
struct Trial(TrivialRegisterPassable):
    var records: Int
    var rows: Int
    var workers: Int
    var repeats: Int
    var wire: Bool
    var csv: Bool
    var profile: Bool


def sample[
    M: Metrics
](
    gpu: GPU,
    trial: Trial,
    plan: ReductionPlan,
    left: RecordSet,
    right: RecordSet,
) raises:
    for iteration in range(trial.repeats + 1):
        var file = Output(
            "/dev/null",
            header(plan.projection.schema, False),
            [],
            False,
            trial.workers,
        )
        var stats = DeviceStats()
        stats.stages.enabled = trial.profile
        var start = perf_counter()
        var (decoded, rows, reduced) = consume[M](
            gpu, plan, left, right, file, stats
        )
        gpu.ctx.synchronize()
        if gpu.partner:
            gpu.partner.value().ctx.synchronize()
        var elapsed = perf_counter() - start
        file^.close()
        if decoded != trial.records or reduced != decoded or rows != trial.rows:
            raise Error(
                t"Expected all records valid, all on GPU and exact rows, got"
                t" {decoded} {reduced} {rows}"
            )
        if gpu.partner and stats.secondary != right.count:
            raise Error("Second device did not reduce its entire input")
        if iteration:
            print(
                "trial",
                iteration,
                "records",
                decoded,
                "rows",
                rows,
                "gpu0",
                decoded - stats.secondary,
                "gpu1",
                stats.secondary,
                "seconds",
                elapsed,
                "group_s",
                stats.group_time,
                "publish_s",
                stats.publish_time,
                "Mpps",
                Float64(decoded) / elapsed / 1e6,
            )
            stats.stages.show()


def measure[M: Metrics](gpu: GPU, path: String, trial: Trial) raises:
    var start = perf_counter()
    var file = FileWindows(
        path,
        method="pread",
        window_bytes=24 << 20,
        lookahead=MAX_SNAP + 24,
        readers=trial.workers,
    )
    file.attach(gpu.ctx)
    var (free, _) = gpu.ctx.get_memory_info()
    var budget = Int(free) * 7 // 8
    if gpu.partner:
        var (other, _) = gpu.partner.value().ctx.get_memory_info()
        budget = min(budget, Int(other) * 7 // 8)
    var n = trial.records
    if n > budget // (size_of[Packet]() + per_record[M]()):
        raise Error("The unpartitioned input must fit on device zero")
    var input = ReadPlan(
        n,
        budget,
        min(n, 524288),
        trial.workers,
        60_000_000,
        False,
        trial.wire,
        DecodePolicy("device"),
    )
    var chunk = Fragment(gpu.ctx, False)
    if (
        not chunk.read(gpu, file, input, 0, file.size)
        or chunk.truncated
        or chunk.staged
        or chunk.records != n
    ):
        raise Error("Expected an exact, complete device-decoded input")
    var room = budget - len(chunk.packets)
    var hint = size_hint(gpu.ctx, chunk.packets, n, room)
    var (parts, rows) = workspace[M](
        n,
        hint,
        len(chunk.ticks),
        2 if gpu.partner else 1,
        room,
        budget,
        not trial.csv,
    )
    if not parts:
        raise Error("Insufficient workspace")
    var plan = ReductionPlan(
        n,
        hint,
        parts,
        rows,
        chunk.last,
        Policy(3601_000_000, 121_000_000, 0),
        Projection(
            RUSTIFLOW if M == Detailed else BASIC, False, not trial.csv, False
        ),
        trial.workers,
    )
    print(
        "load_and_plan_s",
        perf_counter() - start,
        "indexed",
        chunk.indexed,
        "parts",
        parts,
        "hash_hint",
        hint,
        "workers",
        trial.workers,
    )
    if gpu.partner:
        start = perf_counter()
        var split = partition(
            gpu.ctx, gpu.partner.value(), chunk.packets, n, chunk.ticks, room
        )
        if not split:
            raise Error("Need two nonempty owners and compaction space")
        ref owners = split.value()
        var secondary = len(owners.other) // size_of[Packet]()
        var left = RecordSet(
            chunk.packets.copy(), n - secondary, Span(owners.first_ticks)
        )
        var right = RecordSet(
            owners.other.copy(), secondary, Span(owners.second_ticks)
        )
        print(
            "route_s",
            perf_counter() - start,
            "peer",
            Int(gpu.partner.value().peer),
            "exchange_bytes",
            len(owners.other),
        )
        sample[M](gpu, trial, plan, left, right)
    else:
        var all = RecordSet(chunk.packets.copy(), n, Span(chunk.ticks))
        sample[M](gpu, trial, plan, all, all)


def main() raises:
    var args = argv()
    if len(args) != 10 and (len(args) != 11 or args[10] != "--profile"):
        raise Error(
            "resident FILE RECORDS ROWS WORKERS GPUS REPEATS captured|wire"
            " basic|rustiflow none|csv [--profile]"
        )
    var gpus = Int(args[5])
    var trial = Trial(
        Int(args[2]),
        Int(args[3]),
        Int(args[4]),
        Int(args[6]),
        args[7] == "wire",
        args[9] == "csv",
        len(args) == 11,
    )
    if not (
        1 <= gpus <= 2
        and 1 <= trial.records <= 1 << 30
        and trial.rows > 0
        and 1 <= trial.workers <= 256
        and 1 <= trial.repeats <= 1000
        and (trial.wire or args[7] == "captured")
        and (trial.csv or args[9] == "none")
        and (args[8] == "basic" or args[8] == "rustiflow")
    ):
        raise Error("Invalid resident measurement parameters")
    var gpu = GPU(gpus, "auto")
    print(
        "gpus", gpus, "length", args[7], "features", args[8], "output", args[9]
    )
    if args[8] == "basic":
        measure[Totals](gpu, String(args[1]), trial)
    else:
        comptime if GPU_FP64:
            measure[Detailed](gpu, String(args[1]), trial)
        else:
            raise Error("Detailed aggregation requires double precision")
