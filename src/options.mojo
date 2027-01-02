"""Offline processing options and per-file execution counters."""

from std.builtin.globals import global_constant
from std.pathlib import Path
from std.sys import is_defined, num_physical_cores
from backend import DecodePolicy
from session import Policy
from schema import RUSTIFLOW, UNSW, NAMES
from export import Projection
from device import DeviceStats
from ingest import Fragment

comptime VERSION = "mojopps 0.1.0"
comptime HELP = """Extract bidirectional flows from pcap and pcapng captures.

Usage: mojopps [options] [pcap] FILE...
Each file closes its own flows. Multiple files share one output header.
Use -- before filenames that start with a dash.

Examples:
  mojopps -f basic capture.pcap > flows.csv
  mojopps -o parquet --export-path flows.parquet a.pcap b.pcapng
  mojopps -o none --stats capture.pcap

Output:
  -f, --features NAME            rustiflow (default), basic, cidds, cic,
                                 nfstream, custom, unsw-nb15
  -o, --output FORMAT            csv (default), parquet, none or print (CSV)
  --export-path PATH             Overwrite PATH (default: stdout)
  --no-header                    Omit CSV column names
  --drop-contaminant-features    Use RustiFlow's clean projection
  --stats                        Write timings and counts to stderr

Capture and sessions:
  --length-source captured|wire  Infer missing byte counts only with wire
  --active-timeout S             Default 3600 seconds
  --idle-timeout S               Default 120 seconds
  --expiration-check-interval S  Default 60 seconds
  --early-export S               Emit cumulative snapshots

Execution:
  --io MODE                      auto (default), mmap, uring, direct or pread
  --window-mib N                 Staging window size, default 8 MiB
  --threads N                    Host workers (default physical cores)
  --batch N                      Maximum records per window
  -h, --help                     Show this help
  -V, --version                  Show the version"""

comptime GPU_HELP = """  --backend cpu|gpu              Default cpu

GPU options:
  --gpus 1|2                     Devices for resident GPU reduction (default 1)
  --gpu-decode auto|host|device   Decoder for the resident GPU path
  --gpu-routing mirror|compact|split   Owner routing policy for two devices
  --gpu-exchange auto|peer|staged   Transfer policy for two devices
  --gpu-memory-mib N             Resident flow budget, excluding I/O and context
  --gpu-stripes N                Route keys in N bounded passes per device
  --gpu-stream-keys N            Keep state for N distinct keys per GPU across tiles
  --gpu-tile-mib N               Target per-reader tile, a multiple of --window-mib
  --gpu-partitions N             Minimum key partitions (power of two, default auto)
  --profile                      Serialize resident GPU stages and time them"""


def _value(
    args: Span[StaticString, ImmStaticOrigin], i: Int
) raises -> StaticString:
    if (
        i == len(args)
        or args[i] == ""
        or args[i].startswith("--")
        or args[i] == "-f"
        or args[i] == "-o"
    ):
        raise Error(String("Missing value for ", args[i - 1]))
    return args[i]


def _integer(args: Span[StaticString, ImmStaticOrigin], i: Int) raises -> Int:
    var value = _value(args, i)
    try:
        return Int(value)
    except:
        raise Error(
            String(
                "Expected an integer for ", args[i - 1], ", got '", value, "'"
            )
        )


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
    var stream_keys: Int
    var tile: Int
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
        self.stream_keys = 0
        self.tile = 0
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
        var routing = False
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
                match arg:
                    case "--backend":
                        var v = _value(args, i)
                        if v != "cpu" and v != "gpu":
                            raise Error(
                                String(
                                    "Unknown backend '",
                                    v,
                                    "'. Choose cpu or gpu",
                                )
                            )
                        self.backend = String(v)
                    case "--io":
                        var v = _value(args, i)
                        self.io = String(v)
                    case "--length-source":
                        var v = _value(args, i)
                        if v != "captured" and v != "wire":
                            raise Error("Choose captured or wire for lengths")
                        self.use_wire = v == "wire"
                    case "--gpu-decode":
                        var v = _value(args, i)
                        self.decoder = DecodePolicy(v)
                    case "--gpus":
                        self.gpus = _integer(args, i)
                        if self.gpus != 1 and self.gpus != 2:
                            raise Error("Choose one or two devices")
                    case "--gpu-routing":
                        var v = _value(args, i)
                        routing = True
                        if v != "mirror" and v != "compact" and v != "split":
                            raise Error(
                                "Choose mirror, compact or split for routing"
                            )
                        self.compact = v != "mirror"
                        self.split = v == "split"
                    case "--gpu-exchange":
                        var v = _value(args, i)
                        if v != "auto" and v != "staged" and v != "peer":
                            raise Error(
                                "Choose auto, peer or staged for exchange"
                            )
                        self.exchange = String(v)
                    case "--gpu-memory-mib":
                        var mib = _integer(args, i)
                        if mib < 1 or mib > (Int.max >> 20):
                            raise Error("Invalid GPU memory budget")
                        self.budget = mib << 20
                    case "--gpu-stripes":
                        self.stripes = _integer(args, i)
                        if self.stripes < 1 or self.stripes > 128:
                            raise Error("Use 1 to 128 GPU stripes")
                    case "--gpu-stream-keys":
                        self.stream_keys = _integer(args, i)
                        if self.stream_keys < 1 or self.stream_keys > 1 << 26:
                            raise Error(
                                "Use 1 to 67108864 stream keys per owner"
                            )
                    case "--gpu-tile-mib":
                        self.tile = _integer(args, i)
                        if self.tile < 1 or self.tile > 65536:
                            raise Error("Use a tile of 1 to 65536 MiB")
                    case "--gpu-partitions":
                        self.partitions = _integer(args, i)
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
                        self.window = _integer(args, i)
                        if self.window < 1 or self.window > 1024:
                            raise Error("Window size must be 1 to 1024 MiB")
                    case "--threads":
                        self.workers = _integer(args, i)
                    case "--batch":
                        self.batch = _integer(args, i)
                        if self.batch < 1 or self.batch > 16777216:
                            raise Error("Batch must be between 1 and 16777216")
                    case "-f" | "--features":
                        var v = _value(args, i)
                        self.projection.schema = -1
                        for j in range(comptime (len(NAMES))):
                            if v == global_constant[NAMES]()[j]:
                                self.projection.schema = j
                        if self.projection.schema < 0:
                            raise Error(String("Unknown feature set ", v))
                    case "-o" | "--output":
                        var v = _value(args, i)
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
                        var v = _value(args, i)
                        self.path = String(v)
                    case "--active-timeout" | "--idle-timeout" | "--expiration-check-interval" | "--early-export":
                        var seconds = Int64(_integer(args, i))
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
                i += 1
        if not len(self.inputs):
            raise Error("Missing input capture")
        if (self.decoder.host or self.decoder.device) and self.backend != "gpu":
            raise Error("--gpu-decode requires --backend gpu")
        if self.use_wire and self.projection.schema == UNSW:
            raise Error("UNSW uses its own payload visibility and length rules")
        if self.gpus == 2 and self.backend != "gpu":
            raise Error("--gpus 2 requires --backend gpu")
        if self.tile and (not self.stream_keys or self.tile % self.window):
            raise Error("Use --gpu-stream-keys and a window-aligned GPU tile")
        if self.stream_keys:
            if (
                self.backend != "gpu"
                or self.decoder.host
                or self.stripes
                or self.projection.schema == UNSW
                or self.partitions != 1
                or (routing and not self.split)
                or self.io == "mmap"
                or not self.scan
                or self.workers < self.gpus
            ):
                raise Error(
                    "Incompatible GPU streaming policy or unsupported GPU"
                    " schema"
                )
            self.decoder = DecodePolicy("device")
            if self.gpus == 2:
                self.split = True
                self.compact = True
            if self.io == "auto":
                self.io = "pread"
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
            raise Error("Use 1 to 256 workers for --threads")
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

    def may_overlap(self) -> Bool:
        return (
            not is_defined["MOJOPPS_SERIAL_TILES"]()
            and self.stream_keys > 0
            and self.gpus == 1
            and self.workers > 1
            and not self.profile
        )

    def readers(self) -> Int:
        # Keep the positioned readers, framing and a simultaneous host
        # handoff within one worker count. An odd worker goes to the latter.
        if self.split:
            return max(1, self.workers // 2)
        if self.may_overlap():
            return max(1, self.workers // 2)
        return self.workers


struct Report:
    var records: Int
    var largest_batch: Int
    var partitions: Int
    var decoded: Int
    var rows: Int
    var staged: Int
    var indexed: Int
    var stripes: Int
    var stream_files: Int
    var stream_tiles: Int
    var stream_peak_keys: Int
    var stream_staging_bytes: Int
    var stream_staging_slots: Int
    var stream_promoted: Int
    var stream_host_runs: Int
    var stream_ordered_runs: Int
    var stream_split_runs: Int
    var stream_partial_runs: Int
    var stream_overlaps: Int
    var stream_repairs: Int
    var discarded_records: Int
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
        self.stream_files = 0
        self.stream_tiles = 0
        self.stream_peak_keys = 0
        self.stream_staging_bytes = 0
        self.stream_staging_slots = 0
        self.stream_promoted = 0
        self.stream_host_runs = 0
        self.stream_ordered_runs = 0
        self.stream_split_runs = 0
        self.stream_partial_runs = 0
        self.stream_overlaps = 0
        self.stream_repairs = 0
        self.discarded_records = 0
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
        self.stream_repairs += Int(chunk.repaired)
        self.discarded_records += chunk.discarded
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
        self.stream_files += other.stream_files
        self.stream_tiles += other.stream_tiles
        self.stream_peak_keys = max(
            self.stream_peak_keys, other.stream_peak_keys
        )
        self.stream_staging_bytes = max(
            self.stream_staging_bytes, other.stream_staging_bytes
        )
        self.stream_staging_slots = max(
            self.stream_staging_slots, other.stream_staging_slots
        )
        self.stream_promoted += other.stream_promoted
        self.stream_host_runs += other.stream_host_runs
        self.stream_ordered_runs += other.stream_ordered_runs
        self.stream_split_runs += other.stream_split_runs
        self.stream_partial_runs += other.stream_partial_runs
        self.stream_overlaps += other.stream_overlaps
        self.stream_repairs += other.stream_repairs
        self.discarded_records += other.discarded_records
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
