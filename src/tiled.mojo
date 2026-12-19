"""Bounded streaming with persistent, capture-wide GPU ownership."""

from std.sys import size_of, stderr
from max.gpu.host import DeviceContext
from schedule import try_pair
from std.time import perf_counter
from backend import GPU
from capture import MAX_SNAP, Tick
from device import RecordSet, Runs
from flywheel import FileWindows
from ingest import ReadCache, Fragment, ReadPlan, read_pair, resolve_clocks
from ledger import Layout, Ledger
from long_runs import resume
from options import Options, Report
from packet import Packet
from parquet import Output
from exchange import Link
from partition import Split, prepare, distribute
from session import Metrics


def _reject(
    opt: Options, report: Report, reason: StaticString, code: Int = 0
) -> Bool:
    if opt.stats:
        print(
            "stream_rejected",
            reason,
            "code",
            code,
            "completed_tiles",
            report.stream_tiles,
            file=stderr,
        )
    return False


def _route(
    gpu: GPU,
    mut link: Link,
    mut a: Fragment,
    mut b: Fragment,
    budget: Int,
    scan: Int64,
    mut report: Report,
) raises -> Optional[Split]:
    ref partner = gpu.partner.value()
    var start = perf_counter()
    var space0 = budget - len(a.packets)
    var space1 = budget - len(b.packets)
    if not resolve_clocks(partner.ctx, b, a.next_scan, scan, space1):
        return None
    report.clocks_s += perf_counter() - start
    start = perf_counter()
    var local = prepare(gpu.ctx, a.packets, a.records, a.ticks, space0)
    var remote = prepare(partner.ctx, b.packets, b.records, b.ticks, space1)
    if not local or not remote:
        return None
    var routed = distribute(
        gpu.ctx,
        partner,
        link,
        a.packets,
        b.packets,
        local.take(),
        remote.take(),
        allow_empty=True,
    )
    if routed:
        report.split_records += a.records + b.records
        report.decoded1 += b.records - b.staged
        report.range1 += b.records
        report.device.compacted += a.records + b.records
        report.device.exchange(routed.value().exchanged, partner.peer, start)
    return routed^


def _pair[
    M: Metrics
](
    gpu: GPU,
    opt: Options,
    mut report: Report,
    mut left: Ledger[M],
    mut right: Ledger[M],
    split: Split,
    available: Int,
    last: Int64,
    final: Bool,
) raises -> Bool:
    ref ctx = gpu.ctx
    ref other = gpu.partner.value().ctx
    ref stats = report.device.stages
    var t = perf_counter()
    var n0 = len(split.first) // size_of[Packet]()
    var n1 = len(split.second) // size_of[Packet]()
    ref shape = left.shape
    if not shape.fits(
        split.footprint, max(n0, n1), len(split.first_ticks), available
    ):
        return _reject(opt, report, "workspace")
    var a = Runs(ctx, split.first, n0, 0, 1, shape.slots, stats)
    var b = Runs(other, split.second, n1, 0, 1, shape.slots, stats)
    a.finish(ctx, stats)
    b.finish(other, stats)
    var data0 = RecordSet(split.first.copy(), n0, Span(split.first_ticks))
    var data1 = RecordSet(split.second.copy(), n1, Span(split.second_ticks))
    var spilling = stats.now()
    if a.spilled and b.spilled:
        # Distinct owners have private streams, ledgers and tag ranges.
        # Both subtrees join before the common end-of-tile clock sweep.
        # --threads reserves at least one worker per requested GPU.
        debug_assert(opt.workers >= 2)
        var first = Pointer(to=left)
        var second = Pointer(to=right)
        var policy = opt.policy
        var workers = opt.workers

        def lend(i: Int) raises {imm} -> Bool:
            if i:
                return resume(other, second[], b, data1, policy, workers // 2)
            return resume(ctx, first[], a, data0, policy, (workers + 1) // 2)

        if not try_pair(lend):
            return _reject(opt, report, "spill", a.spilled + b.spilled)
    else:
        if a.spilled and not resume(
            ctx, left, a, data0, opt.policy, opt.workers
        ):
            return _reject(opt, report, "spill", a.spilled)
        if b.spilled and not resume(
            other, right, b, data1, opt.policy, opt.workers
        ):
            return _reject(opt, report, "spill", b.spilled)
    if a.spilled or b.spilled:
        _ = stats.lap["spill"](spilling)
    left.advance(ctx, a, data0, last, final, opt.policy, stats)
    right.advance(other, b, data1, last, final, opt.policy, stats)
    var e0 = left.collect(ctx)
    var e1 = right.collect(other)
    if e0 or e1:
        return _reject(opt, report, "state", max(e0, e1))
    report.device.secondary += b.packets
    report.decoded += a.packets + b.packets + a.spilled + b.spilled
    report.reduced += a.packets + b.packets
    report.stream_host_runs += a.long_keys + b.long_keys
    report.device.group_time += perf_counter() - t
    return True


def _reduce_tile[
    M: Metrics
](
    ctx: DeviceContext[],
    opt: Options,
    mut report: Report,
    mut owner: Ledger[M],
    chunk: Fragment,
    final: Bool,
    workers: Int,
    mut groups: Runs,
    t: Float64,
) raises -> Bool:
    ref stats = report.device.stages
    groups.finish(ctx, stats)
    var data = RecordSet(chunk.packets.copy(), chunk.records, Span(chunk.ticks))
    var spilling = stats.now()
    if groups.spilled and not resume(
        ctx, owner, groups, data, opt.policy, workers
    ):
        return _reject(opt, report, "spill", groups.spilled)
    if groups.spilled:
        _ = stats.lap["spill"](spilling)
    owner.advance(ctx, groups, data, chunk.last, final, opt.policy, stats)
    var code = owner.collect(ctx)
    if code:
        return _reject(opt, report, "state", code)
    report.decoded += groups.packets + groups.spilled
    report.reduced += groups.packets
    report.stream_host_runs += groups.long_keys
    report.device.group_time += perf_counter() - t
    return True


def _single[
    M: Metrics, F: def() raises -> Bool, //, overlap: Bool
](
    ctx: DeviceContext[],
    opt: Options,
    mut report: Report,
    mut owner: Ledger[M],
    chunk: Fragment,
    available: Int,
    final: Bool,
    workers: Int,
    read_next: F,
) raises -> Bool:
    # A refusal or exception can leave work on a different stream
    # from the one that owns the input. Preserve the earliest error.
    var ok = False
    var failure: Optional[Error] = None
    try:
        var t = perf_counter()
        if not owner.shape.fits(
            len(chunk.packets), chunk.records, len(chunk.ticks), available
        ):
            return _reject(opt, report, "workspace")
        ref stats = report.device.stages
        var groups = Runs(
            ctx, chunk.packets, chunk.records, 0, 1, owner.shape.slots, stats
        )
        # Submit grouping on the calling thread before sharing work.
        # The device can already assign and scatter while the reader
        # starts. Only the reducer waits for per-group counts.
        var counts = Pointer(to=groups)
        var state = Pointer(to=owner)
        var log = Pointer(to=report)

        def advance(i: Int) raises {imm} -> Bool:
            comptime if overlap:
                if not i:
                    return read_next()
            return _reduce_tile(
                ctx,
                opt,
                log[],
                state[],
                chunk,
                final,
                workers,
                counts[],
                t,
            )

        comptime if overlap:
            ok = try_pair(advance)
        else:
            ok = advance(1)
    except e:
        failure = e^
    if not ok:
        try:
            ctx.synchronize()
        except e:
            if not failure:
                raise e^
        if failure:
            raise failure.take()
    return ok


def _consumer(producer: DeviceContext[], enable: Bool) -> DeviceContext[]:
    """A distinct reduction stream is optional. The ordinary path needs none."""
    if enable:
        try:
            return DeviceContext(Int(producer.device().id), api=producer.api())
        except:
            pass
    return producer.copy()


def _overlap[
    M: Metrics
](
    gpu: GPU,
    ctx: DeviceContext[],
    opt: Options,
    mut file: FileWindows,
    mut current: Fragment,
    plan: ReadPlan,
    pos: Int,
    stop: Int,
    threshold: Int64,
    previous: Fragment,
    mut report: Report,
    mut owner: Ledger[M],
    available: Int,
) raises -> Bool:
    """Join both tasks while the two disjoint packet stores are still owned."""
    # SAFETY: the reader alone mutates the descriptor and current fragment.
    # The read scratch has moved out of previous into current. The reducer
    # owns the previous packets, ledger, groups and report until the join.
    var input = Pointer(to=file)
    var next = Pointer(to=current)

    def read_next() raises {imm} -> Bool:
        return next[].read(gpu, input[], plan, pos, stop, threshold)

    return _single[True](
        ctx,
        opt,
        report,
        owner,
        previous,
        available,
        False,
        opt.workers - plan.workers,
        read_next,
    )


def tiled_capture[
    M: Metrics
](
    gpu: GPU,
    opt: Options,
    path: String,
    mut file: FileWindows,
    mut output: Output,
    mut report: Report,
    budget: Int,
) raises -> Bool:
    """Commit only after the entire private flow table and output pass validation.
    """
    var shape = Layout[M](opt.stream_keys, opt.projection.discard)
    var available = budget - shape.fixed
    var width = opt.window << 20
    # n <= 2**29 even if a single owner receives both complete ranges.
    # Per-tile row counts are bounded by old keys plus two rows per record.
    var limit = min(
        1 << 28,
        (available - shape.table())
        // (opt.gpus * (size_of[Packet]() + 17 + size_of[Tick]())),
    )
    if limit < 1:
        return _reject(opt, report, "budget")
    var target = opt.tile << 20
    if not target:
        target = max(1, min(256, available // (32 * width))) * width
    # Even an empty classic record has a 16-byte header. Leave two
    # windows for a short folded range or a record spanning the boundary.
    limit = min(limit, (target + 2 * width) // 16)
    var workers = opt.readers()
    var plan = ReadPlan(
        limit,
        available,
        opt.batch,
        workers,
        opt.scan,
        False,
        opt.use_wire,
        opt.decoder,
    )
    if opt.stats:
        print(
            "stream_fixed",
            shape.fixed,
            "tile_bytes",
            target,
            "tile_limit",
            limit,
            "history_pages",
            shape.pages,
            file=stderr,
        )
    # Reserve both allocations of a growing next tile before deciding
    # whether the current one can be reduced at the same time.
    var reserve = 2 * limit * size_of[Packet]()
    var ctx0 = _consumer(
        gpu.ctx,
        opt.may_overlap()
        and not gpu.partner
        and file.size > target
        and available > reserve + shape.table(),
    )
    var separate = not (
        ctx0.copy().into_unknown_target()
        == gpu.ctx.copy().into_unknown_target()
    )
    var pending: Optional[Fragment] = None
    var left = Ledger[M](ctx0, shape)
    var right: Optional[Ledger[M]] = None
    var other: Optional[FileWindows] = None
    # Each exchange drains the link. Retain the staging allocation
    # and its events across tiles of this capture only.
    var link: Optional[Link] = None
    if gpu.partner:
        link = gpu.partner.value().channel()
        ref ctx = gpu.partner.value().ctx
        other = FileWindows(
            path,
            method=opt.io,
            window_bytes=width,
            lookahead=MAX_SNAP + 24,
            readers=workers,
        )
        other.value().attach(ctx)
        right = Ledger[M](ctx, shape)
    var cache0 = ReadCache()
    var cache1 = ReadCache()
    var pos = 0
    var threshold = Int64.max
    while pos < file.size:
        var base = (pos // width) * width
        var stop = base + min(file.size - base, target * opt.gpus)
        var a = Fragment(gpu.ctx, opt.profile, cache0^)
        if gpu.partner:
            # Fold a short final range into this tile so both readers have
            # work, including when a record crosses a window boundary.
            var mark = base + target
            if file.size - stop < 2 * width:
                stop = file.size
                mark = base + ((stop - base) // 2 // width) * width
            if mark <= pos:
                return _reject(opt, report, "short")
            var b = Fragment(gpu.partner.value().ctx, opt.profile, cache1^)
            var start = perf_counter()
            if not read_pair(
                gpu,
                plan,
                file,
                other.value(),
                mark,
                a,
                b,
                pos,
                stop,
                threshold,
                repair=True,
            ):
                return _reject(opt, report, "boundary")
            var elapsed = perf_counter() - start
            var previous = report.decode_time
            report.account(a)
            report.account(b)
            report.read_time = 0
            report.decode_time = previous + elapsed
            var split = _route(
                gpu, link.value(), a, b, available, opt.scan, report
            )
            if not split:
                return _reject(opt, report, "routing")
            pos = b.end
            threshold = b.next_scan
            var last = b.last
            cache0 = a^.recycle(plan)
            cache1 = b^.recycle(plan)
            if not _pair(
                gpu,
                opt,
                report,
                left,
                right.value(),
                split.value(),
                available,
                last,
                pos == file.size,
            ):
                return False
        else:
            if pending:
                if not _overlap(
                    gpu,
                    ctx0,
                    opt,
                    file,
                    a,
                    plan,
                    pos,
                    stop,
                    threshold,
                    pending.value(),
                    report,
                    left,
                    available,
                ):
                    return _reject(opt, report, "overlap")
                report.stream_overlaps += 1
                pending = None
            elif not a.read(gpu, file, plan, pos, stop, threshold):
                return _reject(opt, report, "boundary")
            if a.truncated or a.end < stop or not a.records:
                return _reject(opt, report, "boundary")
            report.account(a)
            pos = a.end
            threshold = a.next_scan
            if separate:
                # The producer's allocation and writes must be visible to
                # the consumer even on a final tile with no new read.
                gpu.ctx.synchronize()
            if (
                separate
                and pos < file.size
                and shape.fits(
                    len(a.packets), a.records, len(a.ticks), available - reserve
                )
            ):
                cache0 = a.release_cache(plan)
                pending = a^
            else:

                def no_read() raises -> Bool:
                    return True

                if not _single[False](
                    ctx0,
                    opt,
                    report,
                    left,
                    a,
                    available,
                    pos == file.size,
                    opt.workers,
                    no_read,
                ):
                    return False
                cache0 = a^.recycle(plan)
        report.stream_tiles += 1
    if link:
        report.stream_staging_bytes = link.value().staged_bytes()
        report.stream_staging_slots = link.value().staging_slots()
    _ = link^
    if not report.stream_tiles:
        return _reject(opt, report, "empty")
    # From here onward a failure is an output error. Never retry a file
    # after even one row could have reached the caller's sink.
    report.stream_files = 1
    report.partitions = opt.gpus
    report.rows = left.emitted
    report.stream_peak_keys = left.known
    report.stream_promoted = left.promoted
    report.stream_split_runs = left.separated
    report.stream_partial_runs = left.partial
    report.stream_ordered_runs = left.grouped - left.separated
    var publishing = perf_counter()
    left.publish(ctx0, opt, output, report.device.stages)
    if right:
        ref second = right.value()
        report.rows += second.emitted
        report.stream_peak_keys = max(left.known, second.known)
        report.stream_promoted += second.promoted
        report.stream_split_runs += second.separated
        report.stream_partial_runs += second.partial
        report.stream_ordered_runs += second.grouped - second.separated
        second.publish(
            gpu.partner.value().ctx, opt, output, report.device.stages
        )
    report.device.publish_time += perf_counter() - publishing
    return True
