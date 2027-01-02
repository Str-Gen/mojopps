"""Offline flow extraction from classic pcap and pcapng."""

from parquet import Output, RowBuffer

from options import GPU_HELP, HELP, VERSION, Options, Report
from std.sys import argv, exit, stderr, size_of
from std.time import perf_counter
from backend import (
    CPU,
    GPU,
    Decoder,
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
    NFSTREAM,
    CUSTOM,
    UNSW,
    header,
)
from session import Metrics, Totals, Flow, SHUTDOWN
from features import Detailed, NFStream, ICMP
from unsw import Unsw
from table import Table
from device import (
    MAX_OWNER,
    MAX_TABLE_KEYS,
    size_hint,
    aggregate,
    per_record,
    workspace,
    ReductionPlan,
    RecordSet,
    consume,
)
from ingest import Fragment, ReadPlan, read_pair, resolve_clocks
from partition import prepare, distribute
from replay import Owner, Router, Census, Distributor, Leading
from device_replay import DeviceRouter
from tiled import tiled_capture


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
    var link = partner.channel()
    var routed = distribute(
        gpu.ctx,
        partner,
        link,
        a.packets,
        b.packets,
        local.take(),
        remote.take(),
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
    if opt.stream_keys:
        return tiled_capture[M](gpu, opt, path, file, output, report, budget)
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
        readers=opt.readers(),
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
        # A partial capture can still have a valid Parquet prefix. Try
        # to finish it, but keep the input or transfer error as the cause.
        try:
            output^.close()
        except closing:
            print("warning: output close failed:", closing, file=stderr)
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
            "stream_files",
            report.stream_files,
            "stream_tiles",
            report.stream_tiles,
            "stream_peak_keys",
            report.stream_peak_keys,
            "stream_staging_bytes",
            report.stream_staging_bytes,
            "stream_staging_slots",
            report.stream_staging_slots,
            "stream_promoted",
            report.stream_promoted,
            "stream_host_runs",
            report.stream_host_runs,
            "stream_ordered_runs",
            report.stream_ordered_runs,
            "stream_split_runs",
            report.stream_split_runs,
            "stream_partial_runs",
            report.stream_partial_runs,
            "stream_overlaps",
            report.stream_overlaps,
            "stream_repairs",
            report.stream_repairs,
            "discarded_records",
            report.discarded_records,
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


def _execute(args: Span[StaticString, ImmStaticOrigin]) raises:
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
            raise Error(
                "GPU unavailable in this build. Run 'pixi run --locked build'"
                " from source with a visible GPU and use build/mojopps."
            )


def _help():
    print(HELP)
    comptime if GPU_ENABLED:
        print(GPU_HELP)
    else:
        print("  --backend cpu                  CPU-only build")


def main():
    var args = argv()
    if len(args) == 1:
        _help()
        return
    for i in range(1, len(args)):
        if args[i] == "--":
            break
        if args[i] == "--help" or args[i] == "-h":
            _help()
            return
        if args[i] == "--version" or args[i] == "-V":
            print(VERSION)
            return
    try:
        _execute(args)
    except e:
        print("mojopps:", e, file=stderr)
        print("Run 'mojopps --help' for usage.", file=stderr)
        exit(1)
