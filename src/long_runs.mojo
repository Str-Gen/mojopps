"""Resume very long runs on the host without abandoning ordinary GPU keys."""

from std.math import ceildiv
from std.sys import size_of, simd_width_of
from std.bit import count_trailing_zeros
from std.sys.info import Endian
from std.memory import pack_bits
from max.algorithm import parallelize
from max.gpu import global_idx
from max.gpu.host import DeviceContext
from backend import Staging
from capture import Tick
from continuation import Saved, _lookup, SHORT, LONG, LARGE
from device import Runs, RecordSet, BLOCK
from features import Detailed, measurements
from group import Bytes, MutableBytes, Output, LONG_TAG, MAX_LONG, gather
from history import Interval
from ledger import Ledger
from packet import Packet
from reduce import Cursor, Result, RunBounds
from schedule import distribute
from session import Metrics, Policy, Session


def _bind[
    M: Metrics, stride: Int
](
    data: Bytes,
    representatives: Output,
    slots: Output,
    keys: MutableBytes,
    states: MutableBytes,
    control: Output,
    count: UInt32,
    known: UInt32,
    limit: UInt32,
    mask: UInt32,
    active: Int64,
    idle: Int64,
    early: Int64,
):
    """Replace each representative with its unique persistent state index."""
    comptime assert size_of[Saved[M]]() == stride
    var i = global_idx.x
    if i >= Int(count):
        return
    var entry = representatives.unsafe_offset(i)
    var p = data.unsafe_bitcast[Packet]().unsafe_offset(Int(entry[]))[]
    var index = _lookup(p, slots, keys, control, known, limit, mask)
    if index >= Int(known):
        # The representative need not be first. An unopened cursor takes
        # its direction, history and clocks from the first ordered step.
        states.unsafe_bitcast[Saved[M]]().unsafe_offset(index).unsafe_write(
            Saved[M](Cursor[M](p, Policy(active, idle, early)), -1)
        )
    entry[] = UInt32(index)


def _sync_states[
    M: Metrics, //, upload: Bool
](
    ctx: DeviceContext[],
    ledger: Ledger[M],
    indices: List[UInt32],
    mut states: List[Saved[M]],
    mut history: List[Interval],
) raises:
    comptime stride = size_of[Saved[M]]()
    var ptr = states.unsafe_ptr().unsafe_bitcast[UInt8]()
    try:
        # The tags are assigned in decreasing order in the tail of groups.
        for j in range(len(indices)):
            var i = Int(indices[len(indices) - j - 1])
            var state = ledger.states.create_sub_buffer[.uint8](
                i * stride, stride
            )
            comptime if upload:
                ctx.enqueue_copy(state, ptr.unsafe_offset(j * stride))
            else:
                ctx.enqueue_copy(ptr.unsafe_offset(j * stride), state)
    finally:
        ctx.synchronize()
    comptime if M == Detailed:
        comptime width = size_of[Interval]()
        try:
            for j in range(len(indices)):
                var i = Int(indices[len(indices) - j - 1])
                var page = states[j].page
                var start = 2 * SHORT * i
                var extent = 2 * SHORT
                if page >= 0:
                    start = 2 * SHORT * ledger.shape.keys + 2 * LONG * page
                    extent = 2 * LONG
                for d in range(2):
                    var n = states[j].cursor.history_extent(d)
                    if not n:
                        continue
                    var local = 2 * LONG * j + d * (2 * LONG - n)
                    var pos = start + d * (extent - n)
                    var remote = ledger.scratch.create_sub_buffer[.uint8](
                        pos * width, n * width
                    )
                    var addr = (
                        history.unsafe_ptr()
                        .unsafe_offset(local)
                        .unsafe_bitcast[UInt8]()
                    )
                    comptime if upload:
                        ctx.enqueue_copy(remote, addr)
                    else:
                        ctx.enqueue_copy(addr, remote)
        finally:
            ctx.synchronize()


def _select_tags(
    mask: ImmSpan[UInt8, _],
    count: Int,
    var pos: Int,
    width: Int,
    mut selected: List[UInt32],
    tags: MutSpan[UInt8, _],
) -> Int:
    """Gather the next ordered run of indices. Return -1 on an invalid tag."""
    debug_assert(0 < count <= MAX_LONG and 0 <= pos <= len(mask))
    debug_assert(width > 0 and (count == 1 or len(tags) >= width))
    selected.clear()
    # pack_bits maps the first lane to the low bit on little-endian hosts.
    # Limit the mask to one unsigned integer. Each vector must fit both
    # the remaining input and the available slots even if every tag matches.
    comptime if Endian.native() == .little:
        comptime lanes = min(64, max(8, simd_width_of[DType.uint8]()))
        # SAFETY: unaligned loads stay within this validated mask.
        while pos + lanes <= len(mask) and len(selected) + lanes <= width:
            var chunk = (
                mask.unsafe_ptr()
                .unsafe_offset(pos)
                .unsafe_load[width=lanes, alignment=1]()
            )
            if pack_bits(chunk.eq(1) | chunk.gt(UInt8(count + LONG_TAG - 1))):
                return -1
            var picks = pack_bits(chunk.ge(LONG_TAG))
            while picks:
                var index = pos + Int(count_trailing_zeros(picks))
                if count > 1:
                    tags[len(selected)] = mask[index] - LONG_TAG
                selected.append(UInt32(index))
                picks &= picks - 1
            pos += lanes
    while pos < len(mask) and len(selected) < width:
        if mask[pos] == 1:
            return -1
        if mask[pos] >= LONG_TAG:
            var tag = mask[pos] - LONG_TAG
            if Int(tag) >= count:
                return -1
            if count > 1:
                tags[len(selected)] = tag
            selected.append(UInt32(pos))
        pos += 1
    return pos


def _group_by_tag(
    tags: ImmSpan[UInt8, _],
    starts: MutSpan[Int, _],
    order: MutSpan[UInt16, _],
):
    """Build ordered per-key ranges for one bounded host batch."""
    var count = len(starts) - 1
    debug_assert(len(tags) <= len(order) and len(tags) <= Int(UInt16.max) + 1)
    for j in range(count):
        starts[j] = 0
    for tag in tags:
        starts[Int(tag)] += 1
    var limit = 0
    for j in range(count):
        limit += starts[j]
        starts[j] = limit
    # Stable counting sort. Scatter backwards so each prefix end
    # becomes the start of its range, preserving capture order.
    for k in range(len(tags)):
        var i = len(tags) - 1 - k
        var j = Int(tags[i])
        starts[j] -= 1
        order[starts[j]] = UInt16(i)
    starts[count] = limit


def _unbroken(
    mut cursor: Cursor[Detailed],
    packets: ImmSpan[Packet, _],
    last: Int,
    policy: Policy,
    ticks: ImmSpan[Tick, _],
    intervals: MutPointer[Interval, MutUntrackedOrigin],
) -> Bool:
    """Process four independent streams in order, or leave the cursor alone."""
    if policy.early or not len(packets):
        return False
    var initial = cursor.flow.session.copy() if cursor.opened else Session(
        packets[0], policy
    )
    var bounds = RunBounds(initial)
    for p in packets:
        bounds.include(p)
    if len(ticks):
        bounds.latest = max(bounds.latest, ticks[len(ticks) - 1].ts)
    if not bounds.uninterrupted(initial, policy):
        return False
    if not cursor.opened:
        cursor = Cursor[Detailed](packets[0], policy)
    var core = cursor.flow.metrics.copy()
    var sides = core.dirs.copy()
    var state = Pointer(to=cursor)
    var common = Pointer(to=core)
    var dirs = sides.unsafe_ptr()

    def visit(task: Int) {imm}:
        # SAFETY: only task zero writes the cursor and the two private
        # LONG ranges. Each other task owns a separate metrics copy.
        # All borrowers join before the result is assembled.
        if task == 0:
            for p in packets:
                var d = state[].flow.session.direction(p)
                state[].track(p, d, intervals, 2 * LONG)
                _ = state[].flow.session.observe(p, d)
        elif task == 1:
            var prev = initial.last
            for i in range(len(packets)):
                ref p = packets[i]
                var d = initial.direction(p, i)
                common[].add[False](p, d, prev)
                prev = max(prev, p.ts)
        else:
            var side = task - 2
            for i in range(len(packets)):
                ref p = packets[i]
                var d = initial.direction(p, i)
                if d == side:
                    dirs.unsafe_offset(side)[].update(p, measurements(p))

    parallelize(visit, 4, 4)
    var history = cursor.flow.metrics.copy()
    comptime for d in range(2):
        # Completed bulks depend on both directions. TCP overlap counts
        # travel with the session. All other fields belong to this side.
        sides[d].packets = core.dirs[d].packets.copy()
        sides[d].size = core.dirs[d].size.copy()
        sides[d].duration = core.dirs[d].duration.copy()
        sides[d].retrans = history.dirs[d].retrans
    core.dirs = sides^
    cursor.flow.metrics = core^
    cursor.opened = True
    cursor.previous = last
    return True


def resume[
    M: Metrics
](
    ctx: DeviceContext[],
    mut ledger: Ledger[M],
    runs: Runs,
    data: RecordSet,
    policy: Policy,
    workers: Int,
) raises -> Bool:
    """Lend just the oversized cursors to the CPU, then return them to their
    device before the common end-of-tile sweep. Nothing is published here.
    """
    var count = runs.long_keys
    if not count or count > MAX_LONG:
        return False
    var ids = List[UInt32](unsafe_uninit_length=count)
    var mask = List[UInt8](unsafe_uninit_length=data.count)
    var tail = runs.groups.create_sub_buffer[.uint32](data.count - count, count)
    comptime stride = size_of[Saved[M]]()
    ctx.enqueue_function[_bind[M, stride]](
        data.packets,
        tail,
        ledger.slots,
        ledger.keys,
        ledger.states,
        ledger.control,
        UInt32(count),
        UInt32(ledger.known),
        UInt32(ledger.shape.keys),
        UInt32(ledger.shape.slots - 1),
        policy.active,
        policy.idle,
        policy.early,
        grid_dim=ceildiv(count, BLOCK),
        block_dim=BLOCK,
    )
    try:
        ctx.enqueue_copy(ids.unsafe_ptr(), tail)
        ctx.enqueue_copy(mask.unsafe_ptr(), runs.spill)
    finally:
        ctx.synchronize()
    for i in ids:
        if Int(i) >= ledger.shape.keys:
            return False
    var states = List[Saved[M]](unsafe_uninit_length=count)
    var histories = List[Interval](
        unsafe_uninit_length=2 * LONG * count if M == Detailed else 1
    )
    _sync_states[upload=False](ctx, ledger, ids, states, histories)

    # A long run occupies no space in either compact prefix. Reuse the
    # unused tails of order and groups for indexed gathers. This fits even
    # when the original workspace plan leaves no free device memory.
    comptime record = size_of[Packet]()
    comptime words = record // size_of[UInt32]()
    # Each gather destination must be Packet-aligned. A group offset
    # alone guarantees only UInt32 alignment.
    var base = ceildiv(runs.distinct, words) * words
    # A single key keeps capture order without a UInt16 permutation.
    # Allow up to 16 MiB of packets there. Multiple keys need indices
    # through the last element of the gather, so cap them at 65,536.
    comptime positions = Int(UInt16.max) + 1
    var ceiling = positions if count > 1 else (16 << 20) // record
    var width = min(ceiling, (data.count - base) // words)
    if width <= 0:
        return False
    width = min(width, runs.spilled)
    var selected = List[UInt32](capacity=width)
    # Reserve once. resize stays within that capacity and each copy
    # completes before a host reader can access the new prefix.
    var target = Staging[Packet](ctx, width)
    ref packets = target.data
    packets.resize(unsafe_uninit_length=width)
    var tags = List[UInt8](unsafe_uninit_length=width if count > 1 else 0)
    comptime GRAIN = 1024
    # A single cursor needs no sorting. For independent keys, amortize
    # the worker join over the full gather. The last index fits UInt16.
    var batch = min(width, GRAIN) if count == 1 else width
    var starts = List[Int](unsafe_uninit_length=count + 1)
    var order = List[UInt16](unsafe_uninit_length=batch)
    # One step can close a session and save its replacement.
    var capacity = min(ledger.shape.rows, 2 * batch)
    # Only initialized slots enter the DMA below. save() also clears
    # their padding so an empty result need not touch the entire reserve.
    var rows = List[Result[M]](unsafe_uninit_length=max(1, capacity))
    var result = rows.unsafe_ptr().unsafe_bitcast[UInt8]()
    comptime row = size_of[Result[M]]()
    var pos = 0
    var emitted = ledger.emitted
    while pos < data.count:
        pos = _select_tags(Span(mask), count, pos, width, selected, Span(tags))
        if pos < 0:
            return False
        var n = len(selected)
        if not n:
            break
        var input = runs.order.create_sub_buffer[.uint32](runs.packets, n)
        var subset = runs.groups.create_sub_buffer[.uint32](
            base, n * words
        ).create_sub_buffer[.uint8](0, n * record)
        try:
            ctx.enqueue_copy(input, selected.unsafe_ptr())
            ctx.enqueue_function[gather](
                data.packets,
                input,
                subset,
                UInt32(n),
                grid_dim=ceildiv(n, BLOCK),
                block_dim=BLOCK,
            )
            ctx.enqueue_copy(
                packets.unsafe_ptr().unsafe_bitcast[UInt8](), subset
            )
        finally:
            ctx.synchronize()
        comptime if M == Detailed:
            if count == 1 and n >= 8192 and workers >= 4:
                ref cursor = rebind[Cursor[Detailed]](states[0].cursor)
                if _unbroken(
                    cursor,
                    packets[:n],
                    Int(selected[n - 1]),
                    policy,
                    data.ticks,
                    histories.unsafe_ptr().unsafe_origin_cast[
                        MutUntrackedOrigin
                    ](),
                ):
                    continue
        for begin in range(0, n, batch):
            var written: UInt32 = 0
            var pending = Pointer(to=written).unsafe_origin_cast[
                MutUntrackedOrigin
            ]()
            var saved = states.unsafe_ptr()
            var intervals = histories.unsafe_ptr().unsafe_origin_cast[
                MutUntrackedOrigin
            ]()
            var output = result.unsafe_origin_cast[MutUntrackedOrigin]()
            var scans = data.ticks.unsafe_ptr()
            var events = len(data.ticks)
            var end = min(n, begin + batch)

            # SAFETY: each tag is assigned to one worker. Cursor and history
            # stores are disjoint. The result counter in save() is atomic.
            # All captures stay alive through the synchronous join.
            def visit(i: Int, j: Int) {imm}:
                var start = 2 * LONG * j if M == Detailed else 0
                saved.unsafe_offset(j)[].cursor.step(
                    packets[i],
                    Int(selected[i]),
                    policy,
                    scans,
                    events,
                    intervals.unsafe_offset(start),
                    2 * LONG,
                    output,
                    pending,
                    UInt32(capacity),
                )

            if count == 1:
                for i in range(begin, end):
                    visit(i, 0)
            else:
                _group_by_tag(tags[begin:end], Span(starts), Span(order))

                def consume(j: Int) {imm}:
                    for k in range(starts[j], starts[j + 1]):
                        visit(begin + Int(order[k]), j)

                var lanes = min(workers, ceildiv(end - begin, GRAIN))
                distribute(consume, count, lanes)
            if written and capacity:
                if (
                    Int(written) > capacity
                    or emitted + Int(written) > ledger.shape.rows
                ):
                    return False
                var dst = ledger.results.create_sub_buffer[.uint8](
                    emitted * row, Int(written) * row
                )
                try:
                    ctx.enqueue_copy(dst, result)
                finally:
                    ctx.synchronize()
            emitted += Int(written)
    var promoted = ledger.promoted
    for j in range(count):
        ref state = states[j]
        if not len(data.ticks):
            state.cursor.previous = -1
        comptime if M == Detailed:
            if (
                state.page < 0
                and max(
                    state.cursor.history_extent(0),
                    state.cursor.history_extent(1),
                )
                > SHORT
            ):
                if promoted == ledger.shape.pages:
                    return False
                state.page = promoted
                promoted += 1
    _sync_states[upload=True](ctx, ledger, ids, states, histories)
    var pages = UInt32(promoted)
    var total = UInt32(emitted)
    try:
        if ledger.shape.rows:
            ctx.enqueue_copy(ledger.rows, Pointer(to=total))
        else:
            ledger.emitted = emitted
        if promoted != ledger.promoted:
            ctx.enqueue_copy(
                ledger.control.create_sub_buffer[.uint32](LARGE, 1),
                Pointer(to=pages),
            )
    finally:
        ctx.synchronize()
    _ = rows^
    _ = histories^
    return True
