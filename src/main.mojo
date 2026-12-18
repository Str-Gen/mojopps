"""Offline flow extraction from classic pcap and pcapng."""

from parquet import Output, RowBuffer

from std.builtin.globals import global_constant
from std.pathlib import Path
from std.sys import argv, num_physical_cores, stderr, size_of
from std.time import perf_counter
from backend import (
    CPU,
    GPU,
    Decoder,
    DecodePolicy,
    GPU_ENABLED,
    GPU_FP64,
    LANES,
)
from capture import Reader, Frame, MAX_SNAP
from flywheel import FileWindows
from packet import Packet
from schema import (
    BASIC,
    CIDDS,
    RUSTIFLOW,
    NFSTREAM,
    CUSTOM,
    UNSW,
    NAMES,
    header,
)
from session import Policy, Metrics, Totals, Flow, SHUTDOWN
from features import Detailed, NFStream, ICMP
from unsw import Unsw
from export import Projection
from table import Table
from device import (
    MAX_OWNER,
    MAX_TABLE_KEYS,
    size_hint,
    aggregate,
    per_record,
    workspace,
    DeviceStats,
    ReductionPlan,
    RecordSet,
    consume,
)
from ingest import Fragment, ReadPlan, read_pair, resolve_clocks
from partition import prepare, distribute
from replay import Owner, Router, Census, Distributor, Leading
from device_replay import DeviceRouter

comptime HELP = """mojopps [options] [pcap] FILE...
  Multiple captures share one output header and close flows at each file boundary.
  --backend cpu|gpu              Default cpu
  -f, --features NAME            rustiflow (default), basic, cidds, cic, nfstream, custom, unsw-nb15
  -o, --output csv|parquet|print|none    Default print to stdout
  --export-path PATH             Write output to PATH (overwrites it)
  --no-header                    Suppress column names
  --drop-contaminant-features    Use RustiFlow's clean projection
  --io auto|mmap|uring|direct|pread      File transport (default auto)
  --length-source captured|wire  Infer missing byte counts only with wire
  --gpus 1|2                     Devices for resident GPU reduction (default 1)
  --gpu-decode auto|host|device   Decoder for the resident GPU path
  --gpu-routing mirror|compact|split   Owner routing policy for two devices
  --gpu-exchange auto|peer|staged   Transfer policy for two devices
  --gpu-memory-mib N             Resident flow budget, excluding I/O and context
  --gpu-stripes N                Route keys in N bounded passes per device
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
    var split: Bool
    var use_wire: Bool
    var decoder: DecodePolicy
    var partitions: Int
    var stripes: Int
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
        self.split = False
        self.use_wire = False
        self.decoder = DecodePolicy()
        self.partitions = 1
        self.stripes = 0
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
                    case "--length-source":
                        if v != "captured" and v != "wire":
                            raise Error("Choose captured or wire for lengths")
                        self.use_wire = v == "wire"
                    case "--gpu-decode":
                        self.decoder = DecodePolicy(v)
                    case "--gpus":
                        self.gpus = Int(v)
                        if self.gpus != 1 and self.gpus != 2:
                            raise Error("Choose one or two devices")
                    case "--gpu-routing":
                        if v != "mirror" and v != "compact" and v != "split":
                            raise Error(
                                "Choose mirror, compact or split for routing"
                            )
                        self.compact = v != "mirror"
                        self.split = v == "split"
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
                    case "--gpu-stripes":
                        self.stripes = Int(v)
                        if self.stripes < 1 or self.stripes > 128:
                            raise Error("Use 1 to 128 GPU stripes")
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
        if (self.decoder.host or self.decoder.device) and self.backend != "gpu":
            raise Error("--gpu-decode requires --backend gpu")
        if self.use_wire and self.projection.schema == UNSW:
            raise Error("UNSW uses its own payload visibility and length rules")
        if self.gpus == 2 and self.backend != "gpu":
            raise Error("--gpus 2 requires --backend gpu")
        if self.stripes and (
            self.backend != "gpu"
            or self.compact
            or (not self.decoder.device and self.exchange != "auto")
            or self.projection.schema == UNSW
        ):
            raise Error(
                "Incompatible GPU stripe policy or unsupported GPU schema"
            )
        if self.compact and self.gpus != 2:
            raise Error("Split and compact routing require --gpus 2")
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
    var stripes: Int
    var routed_files: Int
    var visits: Int
    var split_records: Int
    var decoded1: Int
    var range1: Int
    var clocks_s: Float64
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
        self.stripes = 0
        self.routed_files = 0
        self.visits = 0
        self.split_records = 0
        self.decoded1 = 0
        self.range1 = 0
        self.clocks_s = 0
        self.read_time = 0
        self.decode_time = 0
        self.reduced = 0
        self.device = DeviceStats()

    def account(mut self, chunk: Fragment):
        self.records += chunk.records
        self.largest_batch = max(self.largest_batch, chunk.largest_batch)
        self.staged += chunk.staged
        self.indexed += chunk.indexed
        self.read_time += chunk.read_time
        self.decode_time += chunk.decode_time
        self.device.stages.add(chunk.stages)

    def add(mut self, other: Self):
        self.records += other.records
        self.largest_batch = max(self.largest_batch, other.largest_batch)
        self.partitions = max(self.partitions, other.partitions)
        self.decoded += other.decoded
        self.rows += other.rows
        self.staged += other.staged
        self.indexed += other.indexed
        self.stripes = max(self.stripes, other.stripes)
        self.routed_files += other.routed_files
        self.visits += other.visits
        self.split_records += other.split_records
        self.decoded1 += other.decoded1
        self.range1 += other.range1
        self.clocks_s += other.clocks_s
        self.read_time += other.read_time
        self.decode_time += other.decode_time
        self.reduced += other.reduced
        self.device.add(other.device)


def parallel_capture[
    M: Metrics
](
    gpu: GPU,
    opt: Options,
    path: String,
    mut file: FileWindows,
    mut output: Output,
    mut report: Report,
    budget: Int,
    limit: Int,
) raises -> Bool:
    """Verify two speculative readers, then route and reduce in capture order.

    All False returns precede publication, so the caller may replay the
    original descriptor. The two ranges have separate scan index spaces.
    """
    comptime stride = size_of[Packet]()
    ref partner = gpu.partner.value()
    var width = opt.window << 20
    var mark = (file.size // 2 // width) * width
    var workers = opt.workers // 2
    var other = FileWindows(
        path,
        method=opt.io,
        window_bytes=width,
        lookahead=MAX_SNAP + 24,
        readers=workers,
    )
    other.attach(partner.ctx)
    var inputs = ReadPlan(
        limit,
        budget,
        opt.batch,
        workers,
        opt.scan,
        False,
        opt.use_wire,
        opt.decoder,
    )
    var a = Fragment(gpu.ctx, opt.profile)
    var b = Fragment(partner.ctx, opt.profile)
    var start = perf_counter()
    if not read_pair(gpu, inputs, file, other, mark, a, b):
        return False
    var decoded = perf_counter() - start
    start = perf_counter()
    if not resolve_clocks(
        partner.ctx, b, a.next_scan, opt.scan, budget - len(b.packets)
    ):
        return False
    var clocks = perf_counter() - start
    var last = b.last
    var space0 = budget - len(a.packets)
    var space1 = budget - len(b.packets)
    var hint_start = report.device.stages.now()
    var hint = size_hint(gpu.ctx, a.packets, a.records, space0)
    hint += size_hint(partner.ctx, b.packets, b.records, space1)
    _ = report.device.stages.lap["sketch"](hint_start)
    start = perf_counter()
    var local = prepare(gpu.ctx, a.packets, a.records, a.ticks, space0)
    var remote = prepare(partner.ctx, b.packets, b.records, b.ticks, space1)
    if not local or not remote:
        return False
    var routed = distribute(
        gpu.ctx, partner, a.packets, b.packets, local.take(), remote.take()
    )
    if not routed:
        return False
    ref split = routed.value()
    var n0 = len(split.first) // stride
    var n1 = len(split.second) // stride
    var n = max(n0, n1)
    var (parts, rows) = workspace[M](
        n,
        hint,
        len(split.first_ticks),
        max(opt.partitions, 2),
        budget - split.footprint,
        budget,
        opt.projection.discard,
    )
    if not parts:
        return False
    report.account(a)
    report.account(b)
    report.read_time = 0
    report.decode_time = decoded
    report.split_records = report.records
    report.decoded1 = b.records - b.staged
    report.range1 = b.records
    report.clocks_s = clocks
    report.partitions = parts
    report.device.compacted += report.records
    report.device.exchange(split.exchanged, partner.peer, start)
    # Drop independent inputs. Retained parents are charged above.
    _ = a^
    _ = b^
    if opt.stats:
        print(
            "split_owners",
            n0,
            n1,
            "reuse",
            Int(split.reused),
            "owner_storage",
            split.footprint,
            "mark",
            mark,
            "hash_hint",
            hint,
            "partitions",
            parts,
            file=stderr,
        )
    var plan = ReductionPlan(
        report.records,
        hint,
        parts,
        rows,
        last,
        opt.policy,
        opt.projection,
        opt.workers,
    )
    var left = RecordSet(split.first.copy(), n0, Span(split.first_ticks))
    var right = RecordSet(split.second.copy(), n1, Span(split.second_ticks))
    report.decoded, report.rows, report.reduced = consume[M](
        gpu, plan, left, right, output, report.device
    )
    return True


def replay_capture[
    R: Distributor, //, M: Metrics
](
    gpu: GPU,
    var source: R,
    opt: Options,
    mut file: FileWindows,
    mut output: Output,
    mut report: Report,
    budget: Int,
    limit: Int,
) raises -> Bool:
    """Preflight complete keys before any stripe may publish a result."""
    comptime stride = size_of[Packet]()
    var batch = min(opt.batch, file.size // 12 + 1)
    var router = Census(opt.stripes * opt.gpus, opt.profile)
    comptime if not R.ON_HOST:
        batch = 0
    try:
        source.count(gpu, file, router)
    except:
        # The streaming reader handles the original error and valid prefix.
        return False
    var peak = 1
    for count in router.counts:
        peak = max(peak, count)
    if peak > limit or router.events > Int(UInt32.max):
        return False
    var minimum = max(opt.partitions, opt.gpus)
    # Reserve for the largest individual stripe even under complete skew.
    # An idle peer gets a single invalid record for the uniform launch.
    var spare = stride if opt.gpus == 1 else 0
    if peak * stride + spare + source.scratch() > budget:
        return False
    var (safe, _) = workspace[M](
        peak,
        peak * opt.gpus,
        router.events,
        minimum,
        budget - peak * stride - spare,
        budget,
        opt.projection.discard,
    )
    if not safe:
        return False
    var other = gpu.ctx.copy()
    if gpu.partner:
        other = gpu.partner.value().ctx.copy()
    for part in range(opt.stripes):
        var a = part
        var b = part + opt.stripes
        var n0 = router.counts[a]
        var n1 = router.counts[b] if gpu.partner else 0
        if not n0 and not n1:
            continue
        var n = max(n0, n1)
        var space = budget - n * stride - spare
        if router.leading:
            # The retained buffers can be larger than the valid prefixes.
            # If they would leave too little reduction workspace, release
            # them and repeat this stripe at its known exact size.
            var reserved = router.leading.value().left.capacity * stride
            var available = budget - reserved - spare
            var (fits, _) = workspace[M](
                n,
                n * opt.gpus,
                router.events,
                minimum,
                available,
                budget,
                opt.projection.discard,
            )
            if fits:
                space = available
            else:
                router.leading = None
        var pair: Leading
        if router.leading:
            pair = router.leading.take()
        else:
            pair = Leading(
                Owner(gpu.ctx, n0, batch, router.events),
                Owner(other, n1, batch, router.events),
            )
            source.route(gpu, file, router, a, b, pair.left, pair.right)
        ref left = pair.left
        ref right = pair.right
        var start = report.device.stages.now()
        var hint = size_hint(gpu.ctx, left.data, n0, space)
        if gpu.partner:
            hint = max(hint, size_hint(other, right.data, n1, space))
        hint *= opt.gpus
        _ = report.device.stages.lap["sketch"](start)
        var (parts, rows) = workspace[M](
            n,
            hint,
            router.events,
            minimum,
            space,
            budget,
            opt.projection.discard,
        )
        if not parts:
            raise Error("Routing workspace exceeded preflight")
        if opt.stats:
            print(
                "stripe",
                part,
                "owners",
                n0,
                n1,
                "hash_hint",
                hint,
                "partitions",
                parts,
                file=stderr,
            )
        report.partitions = max(report.partitions, parts)
        var plan = ReductionPlan(
            n0 + n1,
            hint,
            parts,
            rows,
            router.last,
            opt.policy,
            opt.projection,
            opt.workers,
        )
        var x = RecordSet(left.data.copy(), max(1, n0), Span(left.ticks))
        var y = RecordSet(right.data.copy(), max(1, n1), Span(right.ticks))
        var (decoded, written, reduced) = consume[M](
            gpu, plan, x, y, output, report.device
        )
        if decoded != n0 + n1:
            raise Error("Inconsistent routed packet count")
        report.decoded += decoded
        report.rows += written
        report.reduced += reduced
    report.stripes = opt.stripes
    report.routed_files = 1
    report.visits = router.visits
    report.largest_batch = router.maximum
    report.records = router.records
    comptime if R.ON_HOST:
        report.staged = router.records
    report.indexed = router.indexed
    report.device.add(router.stats)
    report.read_time = router.frame_s
    report.decode_time = router.decode_s
    if router.truncated:
        print(
            "Warning: truncated final record at offset", router.end, file=stderr
        )
    return True


def resident[
    M: Metrics
](
    gpu: GPU,
    opt: Options,
    path: String,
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
    # Only bounded routing checks each owner's count independently.
    # Grouping can split a large owner over several hash passes.
    var limit = min(
        MAX_OWNER if opt.stripes else MAX_TABLE_KEYS,
        min(file.size // 16 + 1, budget // (stride + per_record[M]())),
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
    if opt.stripes:
        var batch = min(opt.batch, file.size // 12 + 1)
        if opt.decoder.device:
            var device = DeviceRouter(
                batch, opt.workers, opt.scan, opt.use_wire, budget, limit
            )
            return replay_capture[M](
                gpu, device^, opt, file, output, report, budget, limit
            )
        var host = Router(
            opt.stripes * opt.gpus, batch, opt.workers, opt.scan, opt.use_wire
        )
        return replay_capture[M](
            gpu, host^, opt, file, output, report, budget, limit
        )
    if (
        opt.split
        and opt.workers >= 2
        and opt.scan
        and file.method != "mmap"
        and file.size >= 2 * (opt.window << 20)
    ):
        if parallel_capture[M](
            gpu, opt, path, file, output, report, budget, limit
        ):
            return True
        if opt.stats:
            print("split_retry", 1, file=stderr)
    var chunk = Fragment(gpu.ctx, opt.profile)
    var inputs = ReadPlan(
        limit,
        budget,
        opt.batch,
        opt.workers,
        opt.scan,
        opt.io == "auto",
        opt.use_wire,
        opt.decoder,
    )
    if not chunk.read(gpu, file, inputs, 0, file.size):
        return False
    report.account(chunk)
    ref packed = chunk.packets
    ref ticks = chunk.ticks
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
                chunk.last,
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
    if chunk.truncated:
        print(
            "Warning: truncated final record at offset", chunk.end, file=stderr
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
    var reader = Reader(file, opt.use_wire)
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
    if opt.stripes and not opt.decoder.device and mode == "auto":
        mode = "mmap"
    comptime if D == CPU:
        if mode == "auto":
            mode = "mmap"
    var file = FileWindows(
        path,
        method=mode,
        window_bytes=opt.window << 20,
        lookahead=MAX_SNAP + 24,
        readers=max(1, opt.workers // 2) if opt.split else opt.workers,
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
                M == Totals
                or M == ICMP
                or ((M == Detailed or M == NFStream) and GPU_FP64)
            ):
                if not resident[M](
                    rebind[GPU](decoder), opt, opt.inputs[i], file, output, part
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
            "length_source",
            "wire" if opt.use_wire else "captured",
            "gpu_stripes",
            report.stripes,
            "routed_files",
            report.routed_files,
            "route_visits",
            report.visits,
            "split_records",
            report.split_records,
            "range1_records",
            report.range1,
            "gpu0_decoded",
            0 if opt.backend
            == "cpu" else report.records - report.staged - report.decoded1,
            "gpu1_decoded",
            report.decoded1,
            "clocks_s",
            report.clocks_s,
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
    elif opt.projection.schema == NFSTREAM:
        process[NFStream, D](opt, decoder)
    elif opt.projection.schema == CUSTOM:
        process[ICMP, D](opt, decoder)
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
