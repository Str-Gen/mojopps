"""Offline flow extraction from classic pcap and pcapng."""

from std.builtin.globals import global_constant
from std.pathlib import Path
from std.sys import argv, num_physical_cores, stderr
from std.time import perf_counter
from backend import CPU, GPU, Decoder, GPU_ENABLED, LANES
from capture import Reader, Frame
from mapping import Mapping
from packet import Packet
from schema import BASIC, CIDDS, RUSTIFLOW, NAMES, header
from session import Policy, Metrics, Totals
from features import Detailed
from export import Projection
from table import Table

comptime HELP = """mojopps [options] [pcap] FILE
  --backend cpu|gpu              Default cpu
  -f, --features NAME            rustiflow (default), basic, cidds, cic, nfstream, custom
  -o, --output csv|print|none    Default print to stdout
  --export-path PATH             Write CSV to PATH (overwrites it)
  --no-header                    Suppress column names
  --drop-contaminant-features    Use RustiFlow's clean projection
  --threads N                    Host workers (default physical cores)
  --batch N                      Maximum records per window
  --active-timeout S             Default 3600 seconds
  --idle-timeout S               Default 120 seconds
  --expiration-check-interval S   Default 60 seconds
  --early-export S               Emit cumulative snapshots
  --stats                        Write timings and counts to stderr"""


struct Options(Movable):
    var input: String
    var path: String
    var backend: String
    var workers: Int
    var batch: Int
    var projection: Projection
    var names: Bool
    var stats: Bool
    var policy: Policy
    var scan: Int64

    def __init__(out self, args: Span[StaticString, ImmStaticOrigin]) raises:
        self.input = ""
        self.path = "/dev/stdout"
        self.backend = "cpu"
        self.workers = max(1, num_physical_cores())
        self.batch = 0
        self.projection = Projection(RUSTIFLOW, False, False)
        self.names = True
        self.stats = False
        self.policy = Policy(3601_000_000, 121_000_000, 0)
        self.scan = 60_000_000
        var i = 1
        while i < len(args):
            ref arg = args[i]
            i += 1
            if arg == "--stats":
                self.stats = True
            elif arg == "--header" or arg == "--no-header":
                self.names = arg == "--header"
            elif arg == "--drop-contaminant-features":
                self.projection.clean = True
            elif arg == "pcap" and i < len(args):
                continue
            elif not arg.startswith("-"):
                if self.input:
                    raise Error("Expected one input file")
                self.input = String(arg)
            else:
                if i == len(args):
                    raise Error(String("Missing value for ", arg))
                ref v = args[i]
                i += 1
                match arg:
                    case "--backend":
                        self.backend = String(v)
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
                        if v != "csv" and v != "print" and v != "none":
                            raise Error("Choose csv, print or none")
                        self.projection.discard = v == "none"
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
        if not self.input:
            raise Error("Missing input capture")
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
        if Path(self.path).exists():
            var a = Path(self.input).stat()
            var b = Path(self.path).stat()
            if a.st_ino == b.st_ino and a.st_dev == b.st_dev:
                raise Error("Cannot export over the input capture")
        if not self.batch:
            self.batch = 1048576 if self.backend == "gpu" else min(
                524288, 8192 * self.workers
            )


def process[M: Metrics, D: Decoder](opt: Options, decoder: D) raises:
    var start = perf_counter()
    var file = Mapping(opt.input)
    var reader = Reader(file)
    var output = open(opt.path, "w")
    if opt.names:
        var names = header(opt.projection.schema, opt.projection.clean)
        names.write("\n")
        output.write_all(names.as_bytes())
    var capacity = min(file.size // 12 + 1, opt.batch)
    var frames = List[Frame](capacity=capacity)
    var packets = List[Packet](length=capacity, fill=Packet())
    var table = Table[M](opt.workers, opt.policy, opt.projection)
    var read_time = Float64(0)
    var decode_time = Float64(0)
    var records = 0
    var err = String()
    while reader.pos < file.size:
        var base = reader.pos
        var before = perf_counter()
        try:
            reader.fill(file, frames, capacity, opt.scan, opt.workers)
        except e:
            err = String(e)
        var split = perf_counter()
        read_time += split - before
        if len(frames):
            # SAFETY: offsets are relative to the start of this window.
            decoder.run(
                file.data().unsafe_offset(base), frames, packets, opt.workers
            )
            decode_time += perf_counter() - split
            records += len(frames)
            table.batch(packets, len(frames), reader.ticks)
            table.flush(output)
        if err or reader.truncated:
            break
    var (decoded, rows) = table.close(reader.last, output)
    output^.close()
    var elapsed = perf_counter() - start
    if reader.truncated:
        print(
            "Warning: truncated final record at offset", reader.pos, file=stderr
        )
    if opt.stats:
        print(
            "backend",
            opt.backend,
            "workers",
            opt.workers,
            "lanes",
            LANES,
            "records",
            records,
            "packets",
            decoded,
            "rows",
            rows,
            "seconds",
            elapsed,
            "Mpps",
            Float64(decoded) / elapsed / 1e6,
            "frame_s",
            read_time,
            "decode_s",
            decode_time,
            file=stderr,
        )
    if err:
        raise Error(String(err, " near offset ", reader.pos))


def run[D: Decoder, //](opt: Options, decoder: D) raises:
    if opt.projection.schema == BASIC or opt.projection.schema == CIDDS:
        process[Totals, D](opt, decoder)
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
            run(opt, GPU())
        else:
            raise Error("GPU unavailable in this build")
    else:
        raise Error("Choose --backend cpu or gpu")
