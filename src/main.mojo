"""Offline flow extraction from classic pcap and pcapng."""

from parquet import Output, RowBuffer

from std.builtin.globals import global_constant
from std.pathlib import Path
from std.sys import argv, num_physical_cores, stderr, size_of
from std.time import perf_counter
from backend import Staging, CPU, GPU, Decoder, GPU_ENABLED, GPU_FP64, LANES
from capture import Reader, Frame, Tick, MAX_SNAP
from flywheel import FileWindows
from packet import Packet
from schema import BASIC, CIDDS, RUSTIFLOW, UNSW, NAMES, header
from session import Policy, Metrics, Totals, Flow, SHUTDOWN
from features import Detailed
from unsw import Unsw
from export import Projection
from table import Table
from device import (
    size_hint,
    aggregate,
    per_record,
    workspace,
    DeviceStats,
    ReductionPlan,
)
from framing import try_window

comptime HELP = """mojopps [options] [pcap] FILE...
  Multiple captures share one output header and close flows at each file boundary.
  --backend cpu|gpu              Default cpu
  -f, --features NAME            rustiflow (default), basic, cidds, cic, nfstream, custom, unsw-nb15
  -o, --output csv|parquet|print|none    Default print to stdout
  --export-path PATH             Write output to PATH (overwrites it)
  --no-header                    Suppress column names
  --drop-contaminant-features    Use RustiFlow's clean projection
  --io auto|mmap|uring|direct|pread      File transport (default auto)
  --gpus 1|2                     Devices for resident GPU reduction (default 1)
  --gpu-routing mirror|compact    Owner routing policy for two devices
  --gpu-exchange auto|peer|staged   Transfer policy for two devices
  --gpu-memory-mib N             Resident flow budget, excluding I/O and context
  --gpu-partitions N             Minimum key partitions (power of two, default auto)
  --window-mib N                 Staging window size, default 8 MiB
  --threads N                    Host workers (default physical cores)
  --batch N                      Maximum records per window
  --active-timeout S             Default 3600 seconds
  --idle-timeout S               Default 120 seconds
  --expiration-check-interval S   Default 60 seconds
  --early-export S               Emit cumulative snapshots
  --profile                      Serialize resident GPU stages and time them
  --stats                        Write timings and counts to stderr"""


struct Options(Movable):
    var inputs: List[String]
    var path: String
    var backend: String
    var gpus: Int
    var exchange: String
    var compact: Bool
    var partitions: Int
    var budget: Int
    var io: String
    var window: Int
    var workers: Int
    var batch: Int
    var adaptive: Bool
    var projection: Projection
    var names: Bool
    var stats: Bool
    var profile: Bool
    var policy: Policy
    var scan: Int64

    def __init__(out self, args: Span[StaticString, ImmStaticOrigin]) raises:
        self.inputs = []
        self.path = "/dev/stdout"
        self.backend = "cpu"
        self.gpus = 1
        self.exchange = "auto"
        self.compact = False
        self.partitions = 1
        self.budget = Int.max
        self.io = "auto"
        self.window = 8
        self.workers = min(256, max(1, num_physical_cores()))
        self.batch = 0
        self.projection = Projection(RUSTIFLOW, False, False, False)
        self.names = True
        self.stats = False
        self.profile = False
        self.policy = Policy(3601_000_000, 121_000_000, 0)
        self.scan = 60_000_000
        var i = 1
        while i < len(args):
            ref arg = args[i]
            i += 1
            if arg == "--profile":
                self.profile = True
                self.stats = True
            elif arg == "--stats":
                self.stats = True
            elif arg == "--header" or arg == "--no-header":
                self.names = arg == "--header"
            elif arg == "--drop-contaminant-features":
                self.projection.clean = True
            elif arg == "--":
                for j in range(i, len(args)):
                    self.inputs.append(String(args[j]))
                break
            elif arg == "pcap" and not len(self.inputs) and i < len(args):
                continue
            elif not arg.startswith("-"):
                self.inputs.append(String(arg))
            else:
                if i == len(args):
                    raise Error(String("Missing value for ", arg))
                ref v = args[i]
                i += 1
                match arg:
                    case "--backend":
                        self.backend = String(v)
                    case "--io":
                        self.io = String(v)
                    case "--gpus":
                        self.gpus = Int(v)
                        if self.gpus != 1 and self.gpus != 2:
                            raise Error("Choose one or two devices")
                    case "--gpu-routing":
                        if v != "mirror" and v != "compact":
                            raise Error("Choose mirror or compact for routing")
                        self.compact = v == "compact"
                    case "--gpu-exchange":
                        if v != "auto" and v != "staged" and v != "peer":
                            raise Error(
                                "Choose auto, peer or staged for exchange"
                            )
                        self.exchange = String(v)
                    case "--gpu-memory-mib":
                        var mib = Int(v)
                        if mib < 1 or mib > (Int.max >> 20):
                            raise Error("Invalid GPU memory budget")
                        self.budget = mib << 20
                    case "--gpu-partitions":
                        self.partitions = Int(v)
                        if (
                            self.partitions < 1
                            or self.partitions > 128
                            or self.partitions & (self.partitions - 1)
                        ):
                            raise Error(
                                "Use a power of two from 1 to 128 for GPU"
                                " partitions"
                            )
                    case "--window-mib":
                        self.window = Int(v)
                        if self.window < 1 or self.window > 1024:
                            raise Error("Window size must be 1 to 1024 MiB")
                    case "--threads":
                        self.workers = Int(v)
                    case "--batch":
                        self.batch = Int(v)
                        if self.batch < 1 or self.batch > 16777216:
                            raise Error("Batch must be between 1 and 16777216")
                    case "-f" | "--features":
                        self.projection.schema = -1
                        for j in range(comptime (len(NAMES))):
                            if v == global_constant[NAMES]()[j]:
                                self.projection.schema = j
                        if self.projection.schema < 0:
                            raise Error(String("Unknown feature set ", v))
                    case "-o" | "--output":
                        if (
                            v != "csv"
                            and v != "print"
                            and v != "none"
                            and v != "parquet"
                        ):
                            raise Error("Choose csv, parquet, print or none")
                        self.projection.discard = v == "none"
                        self.projection.binary = v == "parquet"
                    case "--export-path":
                        self.path = String(v)
                    case "--active-timeout" | "--idle-timeout" | "--expiration-check-interval" | "--early-export":
                        var seconds = Int64(Int(v))
                        if seconds < 0 or seconds > 4294967295:
                            raise Error("Seconds out of range")
                        var us = seconds * 1_000_000
                        if arg == "--active-timeout":
                            self.policy.active = us + 1_000_000
                        elif arg == "--idle-timeout":
                            self.policy.idle = us + 1_000_000
                        elif arg == "--early-export":
                            if not us:
                                raise Error("Invalid early export interval")
                            self.policy.early = us
                        else:
                            self.scan = us
                    case _:
                        raise Error(String("Unknown option ", arg))
        if not len(self.inputs):
            raise Error("Missing input capture")
        if self.gpus == 2 and self.backend != "gpu":
            raise Error("--gpus 2 requires --backend gpu")
        if self.compact and self.gpus != 2:
            raise Error("--gpu-routing compact requires --gpus 2")
        if self.exchange != "auto" and self.gpus != 2:
            raise Error("--gpu-exchange requires --gpus 2")
        if self.workers < 1 or self.workers > 256:
            raise Error("Use 1 to 256 workers")
        if (
            self.policy.early
            and self.policy.early >= self.policy.active - 1_000_000
        ):
            raise Error("Early export must precede the active timeout")
        if self.projection.discard:
            self.path = "/dev/null"
            self.names = False
        # Check every input, including hard links, before opening the output.
        for path in self.inputs:
            var a = Path(path).stat()
            if Path(self.path).exists():
                var b = Path(self.path).stat()
                if a.st_ino == b.st_ino and a.st_dev == b.st_dev:
                    raise Error("Cannot export over the input capture")
        self.adaptive = self.backend == "cpu" and not self.batch
        if not self.batch:
            self.batch = 524288 if self.backend == "gpu" else min(
                524288, 32768 * self.workers
            )


struct Report:
    var records: Int
    var largest_batch: Int
    var partitions: Int
    var decoded: Int
    var rows: Int
    var staged: Int
    var indexed: Int
    var read_time: Float64
    var decode_time: Float64
    var reduced: Int
    var device: DeviceStats

    def __init__(out self):
        self.records = 0
        self.largest_batch = 0
        self.partitions = 0
        self.decoded = 0
        self.rows = 0
        self.staged = 0
        self.indexed = 0
        self.read_time = 0
        self.decode_time = 0
        self.reduced = 0
        self.device = DeviceStats()

    def add(mut self, other: Self):
        self.records += other.records
        self.largest_batch = max(self.largest_batch, other.largest_batch)
        self.partitions = max(self.partitions, other.partitions)
        self.decoded += other.decoded
        self.rows += other.rows
        self.staged += other.staged
        self.indexed += other.indexed
        self.read_time += other.read_time
        self.decode_time += other.decode_time
        self.reduced += other.reduced
        self.device.add(other.device)


def resident[
    M: Metrics
](
    gpu: GPU,
    opt: Options,
    mut file: FileWindows,
    mut output: Output,
    mut report: Report,
) raises -> Bool:
    # Bound packed records, grouping workspace and output arena separately.
    var (free, _) = gpu.ctx.get_memory_info()
    # Reserve headroom for the runtime and transfers. During a resize,
    # even the old and new packet buffers together must fit in the budget.
    comptime stride = size_of[Packet]()
    var budget = min(opt.budget, Int(free) * 7 // 8)
    if gpu.partner:
        var (other_free, _) = gpu.partner.value().ctx.get_memory_info()
        budget = min(budget, Int(other_free) * 7 // 8)
    # Slots use one-based UInt32 IDs. At a load factor of 1/2 even
    # the largest single partition must round to at most 2**31 slots.
    var limit = min(
        1 << 30, min(file.size // 16 + 1, budget // (stride + per_record[M]()))
    )
    if opt.stats:
        print(
            "resident_budget",
            budget,
            "limit",
            limit,
            "stride",
            stride,
            file=stderr,
        )
    if limit < 1:
        return False
    var packed = gpu.ctx.enqueue_create_buffer[DType.uint8](stride)
    var reader = Reader(file)
    var ticks = List[Tick]()
    var storage = Staging[Frame](gpu.ctx, min(limit, opt.batch))
    ref frames = storage.data
    var staging = List[Packet]()
    var dense = False
    while reader.pos < file.size:
        var base = reader.pos
        var now = perf_counter()
        if dense:
            if report.device.stages.enabled:
                file.select(base)
                _ = report.device.stages.lap["read"](now)
            var upload = report.device.stages.now()
            file.prefetch(base)
            _ = report.device.stages.wait["prefetch"](gpu.ctx, upload)
            if reader.can_segment() and opt.scan:
                var count = try_window(
                    gpu.ctx,
                    file,
                    reader,
                    packed,
                    min(limit, opt.batch),
                    report.records,
                    opt.scan,
                    ticks,
                    report.device.stages,
                )
                if count:
                    report.indexed += count
                    report.records += count
                    report.largest_batch = max(report.largest_batch, count)
                    report.decode_time += perf_counter() - now
                    continue
        var host_start = report.device.stages.now()
        try:
            reader.fill(
                file, frames, min(opt.batch, limit), opt.scan, opt.workers
            )
        except:
            # Replay on the streaming path to export the valid prefix.
            return False
        _ = report.device.stages.lap["host_index"](host_start)
        report.read_time += perf_counter() - now
        if report.records + len(frames) > limit:
            return False
        if len(frames):
            for tick in reader.ticks:
                ticks.append(Tick(tick.index + report.records, tick.ts))
            now = perf_counter()
            var needed = report.records + len(frames)
            if needed * stride > len(packed):
                # Estimate from validated records, grow geometrically if
                # later records are shorter. Never trust a sampled count.
                var estimate = file.size // max(1, reader.pos // needed)
                # Avoid filling the device only to replay a clearly oversized
                # file. The estimate affects scheduling, never record validity.
                if estimate > limit + limit // 4:
                    if needed >= 65536 or reader.pos >= 8 << 20:
                        return False
                    estimate = min(estimate, 65536)
                # Resize only if both allocations fit. A good first estimate
                # no longer reserves a duplicate of the whole capture.
                var room = min(limit, (budget - len(packed)) // stride)
                if room < needed:
                    return False
                var capacity = min(
                    room,
                    max(
                        needed,
                        max(
                            2 * len(packed) // stride, estimate + estimate // 8
                        ),
                    ),
                )
                var larger = gpu.ctx.enqueue_create_buffer[DType.uint8](
                    capacity * stride
                )
                if report.records:
                    var used = report.records * stride
                    gpu.ctx.enqueue_copy(
                        larger.create_sub_buffer[DType.uint8](0, used),
                        packed.create_sub_buffer[DType.uint8](0, used),
                    )
                packed = larger^
            var dst = packed.create_sub_buffer[DType.uint8](
                report.records * size_of[Packet](),
                len(frames) * size_of[Packet](),
            )
            # SAFETY: the window is validated and the copy finishes before refill.
            var host_count = gpu.stage(
                file,
                base,
                frames,
                dst,
                staging,
                opt.workers,
            )
            _ = report.device.stages.lap["stage"](now)
            dense = host_count == 0
            if (
                not report.records
                and host_count >= 1024
                and opt.io == "auto"
                and reader.pos < file.size
            ):
                # The host can skip payload pages when gathering sparse
                # headers. Reuse this descriptor and the current position.
                file.use_mapping()
            report.staged += host_count
            report.records += len(frames)
            report.largest_batch = max(report.largest_batch, len(frames))
            report.decode_time += perf_counter() - now
        if reader.truncated:
            break
    if report.records:
        var (remaining, _) = gpu.ctx.get_memory_info()
        var max_rows: Int
        var hint_start = report.device.stages.now()
        var hint = size_hint(
            gpu.ctx,
            packed,
            report.records,
            min(budget - len(packed), Int(remaining) * 7 // 8),
        )
        _ = report.device.stages.lap["sketch"](hint_start)
        report.partitions, max_rows = workspace[M](
            report.records,
            hint,
            len(ticks),
            max(opt.partitions, opt.gpus),
            min(budget - len(packed), Int(remaining) * 7 // 8),
            budget,
            opt.projection.discard,
        )
        if opt.stats:
            print(
                "resident_records",
                report.records,
                "bytes",
                len(packed),
                "remaining",
                remaining,
                "hash_hint",
                hint,
                "partitions",
                report.partitions,
                file=stderr,
            )
        if not report.partitions:
            return False
        report.decoded, report.rows, report.reduced = aggregate[M](
            gpu,
            ReductionPlan(
                report.records,
                hint,
                report.partitions,
                max_rows,
                reader.last,
                opt.policy,
                opt.projection,
                opt.workers,
            ),
            packed,
            ticks,
            output,
            report.device,
            opt.compact,
            min(budget - len(packed), Int(remaining) * 7 // 8),
        )
    if reader.truncated:
        print(
            "Warning: truncated final record at offset", reader.pos, file=stderr
        )
    return True


def stream[
    M: Metrics, D: Decoder
](
    opt: Options,
    decoder: D,
    mut file: FileWindows,
    mut output: Output,
    mut report: Report,
) raises:
    var reader = Reader(file)
    var capacity = min(file.size // 12 + 1, opt.batch)
    var frames = List[Frame](capacity=capacity)
    var packets = List[Packet]()
    var table = Table[M](opt.workers, opt.policy, opt.projection)
    var err = String()
    while reader.pos < file.size:
        var base = reader.pos
        var before = perf_counter()
        try:
            reader.fill(file, frames, capacity, opt.scan, opt.workers)
        except e:
            err = String(e)
        var split = perf_counter()
        report.read_time += split - before
        if len(frames):
            # SAFETY: offsets are relative to the start of this window.
            if len(packets) < len(frames):
                packets.resize(unsafe_uninit_length=len(frames))
            decoder.run[M == Unsw](file, base, frames, packets, opt.workers)
            report.decode_time += perf_counter() - split
            report.records += len(frames)
            report.largest_batch = max(report.largest_batch, len(frames))
            # Only the application profile reads validated TCP payloads.
            var raw = file.view(base)
            table.batch(packets, len(frames), reader.ticks, Span(frames), raw)
            table.flush(output)
            if (
                opt.adaptive
                and len(frames) == capacity
                and capacity < 8 * opt.batch
            ):
                # Grow geometrically, and only with enough input left to
                # amortize reallocating the frame and packet workspaces.
                var typical = max(1, reader.pos // report.records)
                var remaining = (file.size - reader.pos) // typical
                var hint = min(remaining // 4, table.batch_hint(opt.batch))
                while 2 * capacity <= hint:
                    capacity *= 2
        if err or reader.truncated:
            break
    report.decoded, report.rows = table.close(reader.last, output)
    if reader.truncated:
        print(
            "Warning: truncated final record at offset", reader.pos, file=stderr
        )
    if err:
        raise Error(String(err, " near offset ", reader.pos))


def open_capture[
    D: Decoder
](path: String, opt: Options, decoder: D) raises -> FileWindows:
    # Avoid a second host copy on CPU. For accelerators Flywheel chooses
    # the transport when we attach the context.
    var mode = opt.io.copy()
    comptime if D == CPU:
        if mode == "auto":
            mode = "mmap"
    var file = FileWindows(
        path,
        method=mode,
        window_bytes=opt.window << 20,
        lookahead=MAX_SNAP + 24,
        readers=opt.workers,
    )
    comptime if GPU_ENABLED and D == GPU:
        file.attach(rebind[GPU](decoder).ctx)
    return file^


def process[M: Metrics, D: Decoder](opt: Options, decoder: D) raises:
    var start = perf_counter()
    var file = open_capture[D](opt.inputs[0], opt, decoder)
    # Visit a zero flow with the same projection so empty files also
    # carry the complete typed schema. No CSV conversion is involved.
    var layout = RowBuffer(describe=True)
    if opt.projection.binary:
        var dummy = Flow[M](Packet(), opt.policy)
        comptime if M == Unsw:
            ref u = rebind[Unsw](dummy.metrics)
            u.write[True](layout, dummy.session, SHUTDOWN, opt.projection.clean)
            for _ in range(7):
                layout.value(Int64(0))
        else:
            opt.projection.emit(layout, dummy, SHUTDOWN)
    var output = Output(
        opt.path,
        header(opt.projection.schema, opt.projection.clean),
        layout.data,
        opt.names,
        opt.workers,
    )
    var report = Report()
    report.device.stages.enabled = opt.profile
    _ = report.device.stages.lap["open"](start)
    try:
        for i in range(len(opt.inputs)):
            if i:
                var opened = report.device.stages.now()
                file = open_capture[D](opt.inputs[i], opt, decoder)
                _ = report.device.stages.lap["open"](opened)
            var part = Report()
            part.device.stages.enabled = opt.profile
            comptime if GPU_ENABLED and D == GPU and (
                M == Totals or (M == Detailed and GPU_FP64)
            ):
                if not resident[M](
                    rebind[GPU](decoder), opt, file, output, part
                ):
                    part = Report()
                    stream[M, D](opt, decoder, file, output, part)
            else:
                stream[M, D](opt, decoder, file, output, part)
            report.add(part)
    except e:
        output^.close()
        raise e^
    var closing = report.device.stages.now()
    output^.close()
    _ = report.device.stages.lap["close"](closing)
    var elapsed = perf_counter() - start
    report.device.stages.show()
    if opt.stats:
        print(
            "backend",
            opt.backend,
            "reducer",
            "cpu" if not report.reduced else (
                "gpu" if report.reduced == report.decoded else "mixed"
            ),
            "io",
            file.method,
            "transfer",
            file.transfer_kind(),
            "gpu_indexed",
            report.indexed,
            "gpu_packets",
            report.reduced,
            "gpu0_packets",
            report.reduced - report.device.secondary,
            "gpu_compacted",
            report.device.compacted,
            "gpu1_packets",
            report.device.secondary,
            "host_packets",
            report.decoded - report.reduced,
            "peer_bytes",
            report.device.peer_bytes,
            "staged_exchange_bytes",
            report.device.staged_bytes,
            "exchange_s",
            report.device.exchange_time,
            "group_s",
            report.device.group_time,
            "publish_s",
            report.device.publish_time,
            "gpu_partitions",
            report.partitions,
            "gpu_fp64",
            Int(GPU_FP64),
            "workers",
            opt.workers,
            "lanes",
            LANES,
            "max_batch",
            report.largest_batch,
            "files",
            len(opt.inputs),
            "records",
            report.records,
            "packets",
            report.decoded,
            "rows",
            report.rows,
            "seconds",
            elapsed,
            "Mpps",
            Float64(report.decoded) / elapsed / 1e6,
            "frame_s",
            report.read_time,
            "decode_s",
            report.decode_time,
            "host_decoded",
            report.records if opt.backend == "cpu" else report.staged,
            file=stderr,
        )


def run[D: Decoder, //](opt: Options, decoder: D) raises:
    if opt.projection.schema == BASIC or opt.projection.schema == CIDDS:
        process[Totals, D](opt, decoder)
    elif opt.projection.schema == UNSW:
        process[Unsw, D](opt, decoder)
    else:
        process[Detailed, D](opt, decoder)


def main() raises:
    var args = argv()
    if len(args) == 1 or args[1] == "--help" or args[1] == "-h":
        print(HELP)
        return
    var opt = Options(args)
    if opt.backend == "cpu":
        run(opt, CPU())
    elif opt.backend == "gpu":
        comptime if GPU_ENABLED:
            var start = perf_counter()
            var gpu = GPU(opt.gpus, opt.exchange)
            if opt.stats:
                print("device_init_s", perf_counter() - start, file=stderr)
            run(opt, gpu)
        else:
            raise Error("GPU unavailable in this build")
    else:
        raise Error("Choose --backend cpu or gpu")
