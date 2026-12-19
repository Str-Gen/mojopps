"""Index a dense classic-pcap window in parallel on the accelerator."""

from std.bit import count_trailing_zeros
from std.math import ceildiv
from std.sys import size_of
from max.gpu import WARP_SIZE, global_idx, thread_idx, block_idx
from max.gpu.primitives import block
from max.gpu.host import DeviceContext, DeviceBuffer
from flywheel import FileWindows, HostWindow
from profile import Stages
from capture import Frame, Tick, Reader, MAX_SNAP, word, plausible
from packet import Packet, decode
from group import Bytes, MutableBytes, Input, Output

# Two warps per segment at decode. Short or empty records can exhaust
# this allotment, in which case the host re-reads the unchanged window.
comptime SLOTS = 2 * WARP_SIZE
comptime STEP = 32 * SLOTS
comptime THREADS = 2 * SLOTS
# A validated 64 MiB window plus lookahead leaves its top bit unused.
comptime CHECK_CLOCK = UInt32(1 << 31)


@inline(.always)
def seek(data: Bytes, var pos: Int, stop: Int, size: Int) -> Int:
    """Filter eight byte-aligned candidates at a time, in order."""
    comptime assert MAX_SNAP < (1 << 24)
    comptime ones = UInt64(0x0101010101010101)
    comptime high = UInt64(0x8080808080808080)
    while pos + 8 <= stop and pos + 23 <= size:
        # Little-endian usec, captured and wire lengths each need a
        # zero high byte. Offsets 7, 11 and 15 for all eight lanes fit
        # in two unaligned loads, ending at pos + 22 inclusive.
        var a = word[.uint64](data, pos + 7, False)
        var b = word[.uint64](data, pos + 15, False)
        var caps = (a >> 32) | (b << 32)
        var bits = a | caps | b
        # The subtraction marks every zero byte. A borrow can also flag
        # a nonzero neighbor, so verify all hits with the scalar predicate.
        var live = (bits - ones) & ~bits & high
        # An all-zero region has no positive captured length.
        if not (a | b):
            live = 0
        while live:
            var guess = pos + Int(count_trailing_zeros(live)) // 8
            if plausible(data, guess, size):
                return guess
            live &= live - 1
        pos += 8
    while pos < stop and not plausible(data, pos, size):
        pos += 1
    return pos


def inspect_segments[
    repair: Bool
](
    data: Bytes,
    offsets: Output,
    guesses: Input,
    meta: Output,
    size: UInt32,
    width: UInt32,
    longer: UInt32,
    segments: UInt32,
    next_scan: Int64,
):
    var i = global_idx.x
    if i >= Int(segments):
        return
    # Distribute the remainder across segments. Giving it all to the
    # last lane can double that lane's work and overflow its offset slots
    # even with ordinary minimum-sized UDP records.
    var pos = i * Int(width) + min(i, Int(longer))
    var stop = pos + Int(width) + Int(i < Int(longer))
    # SAFETY: every segment owns four metadata words and a column of
    # offsets. During repair the guesses come from a separate, immutable
    # allocation. No lane reads another lane's writes in this kernel.
    var dst = meta.unsafe_offset(i * 4)
    comptime if repair:
        var guess = guesses.unsafe_offset(i * 4)
        dst.unsafe_store[width=4](guess.unsafe_load[width=4]())
        if not i:
            return
        var expected = Int(guess.unsafe_offset(-3)[])
        if expected == Int(guess[]) or expected < pos or expected >= stop:
            return
        # A bad guess can break both adjacent links. Only repair the
        # first mismatch. Never let a suspect lane rewrite its successor.
        if i > 1 and guess.unsafe_offset(-4)[] != guess.unsafe_offset(-7)[]:
            return
        pos = expected
    else:
        if i:
            pos = seek(data, pos, stop, Int(size))
    # A failed scan invalidates this candidate. Only a full exact chain
    # from offset zero can pass join_segments, even after repair.
    dst.unsafe_store[width=4](SIMD[DType.uint32, 4](0))
    var start = pos
    var count = 0
    var last = 0
    var clock: UInt32 = 0
    while pos < stop:
        if pos + 16 > Int(size) or count == SLOTS:
            return
        var cap = word(data, pos + 8, False)
        var frac = word(data, pos + 4, False)
        var ts = Int64(word(data, pos, False)) * 1_000_000 + Int64(frac)
        if cap > MAX_SNAP or frac >= 1_000_000:
            return
        if ts >= next_scan:
            clock = CHECK_CLOCK
        offsets.unsafe_offset(count * Int(segments) + i)[] = UInt32(pos)
        last = pos
        pos += 16 + Int(cap)
        count += 1
    if pos <= Int(size):
        dst.unsafe_store[width=4](
            SIMD[DType.uint32, 4](
                UInt32(start), UInt32(pos), UInt32(count), UInt32(last) | clock
            )
        )


def join_segments(meta: Output, roots: Output, segments: UInt32):
    """Check all predecessor links and scan counts within one block.

    After inspection only this lane reads its segment start. Reuse that
    word for the exclusive local rank. End offsets remain immutable for
    adjacent lanes, even at block boundaries.
    """
    var i = global_idx.x
    var count: UInt32 = 0
    var status: UInt32 = 0
    if i < Int(segments):
        var m = meta.unsafe_offset(4 * i)
        count = m.unsafe_offset(2)[]
        var expected: UInt32 = meta.unsafe_offset(4 * i - 3)[] if i else 0
        if not count or m[] != expected:
            status = 2
        elif m.unsafe_offset(3)[] & CHECK_CLOCK:
            status = 1
    # Tail padding contributes zero but takes part in both collectives.
    var end = block.prefix_sum[block_size=THREADS](count)
    var state = block.max[block_size=THREADS](status)
    if i < Int(segments):
        meta.unsafe_offset(4 * i)[] = end - count
    if thread_idx.x == THREADS - 1:
        var final = 4 * (min(i + 1, Int(segments)) - 1)
        roots.unsafe_offset(4 * block_idx.x).unsafe_store[width=4](
            SIMD[DType.uint32, 4](
                meta.unsafe_offset(final + 1)[],
                end,
                meta.unsafe_offset(final + 3)[] & ~CHECK_CLOCK,
                state,
            )
        )


def rank_blocks(roots: Output, blocks: UInt32, room: UInt32):
    """Scan all block counts before letting any decoder write a packet.

    A single workgroup visits consecutive stripes of roots. Each lane
    replaces its count with the inclusive rank of the last record. Even
    for malformed input the sum is at most SLOTS * segments, bounded by
    64 MiB // 32. No guess can select a destination outside the allocation.
    """
    var lane = thread_idx.x
    var total: UInt32 = 0
    var state: UInt32 = 0
    for start in range(0, Int(blocks), THREADS):
        var i = start + lane
        var count: UInt32 = 0
        if i < Int(blocks):
            count = roots.unsafe_offset(4 * i + 1)[]
            state = max(state, roots.unsafe_offset(4 * i + 3)[])
        var end = total + block.prefix_sum[block_size=THREADS](count)
        if i < Int(blocks):
            roots.unsafe_offset(4 * i + 1)[] = end
        total = block.broadcast[block_size=THREADS](end, THREADS - 1)
    var status = block.max[block_size=THREADS](state)
    if lane == 0:
        roots.unsafe_offset(4 * Int(blocks))[] = (
            total if status < 2 and total <= room else 0
        )
        roots.unsafe_offset(4 * Int(blocks) + 1)[] = status


def decode_segments(
    data: Bytes,
    offsets: Input,
    meta: Input,
    roots: Input,
    output: MutableBytes,
    segments: UInt32,
    snap: UInt32,
    length_flags: UInt32,
):
    var blocks = ceildiv(Int(segments), THREADS)
    if not roots.unsafe_offset(4 * blocks)[]:
        return
    var i = global_idx.x // SLOTS
    var lane = global_idx.x % SLOTS
    if i >= Int(segments) or lane >= Int(meta.unsafe_offset(4 * i + 2)[]):
        return
    # SAFETY: inspect_segments validated each header and payload in this
    # same immutable device buffer. Prefix sums give disjoint destinations.
    var p = Int(offsets.unsafe_offset(lane * Int(segments) + i)[])
    var cap = word(data, p + 8, False)
    var ts = Int64(word(data, p, False)) * 1_000_000 + Int64(
        word(data, p + 4, False)
    )
    var frame = Frame(ts, UInt32(p + 16), min(snap, cap) | length_flags)
    var j = (
        (
            Int(roots.unsafe_offset((i // THREADS) * 4 - 3)[]) if i
            >= THREADS else 0
        )
        + Int(meta.unsafe_offset(4 * i)[])
        + lane
    )
    output.unsafe_bitcast[Packet]().unsafe_offset(j)[] = decode(data, frame)


comptime _Words = DeviceBuffer[DType.uint32]


struct IndexScratch(Movable):
    """One reader's temporary arrays. Reuse after the window fence only."""

    var offsets: _Words
    var guesses: _Words
    var meta: _Words
    var roots: _Words
    var host: HostWindow[DType.uint32]

    def __init__(out self, ctx: DeviceContext[], n: Int) raises:
        # The next window may begin on a record boundary and gain one
        # segment. Avoid growing the arrays twice in that common case.
        var segments = min(n + 1, (64 << 20) // STEP)
        var words = 4 * ceildiv(segments, THREADS) + 2
        self.offsets = ctx.enqueue_create_buffer[.uint32](segments * SLOTS)
        self.guesses = ctx.enqueue_create_buffer[.uint32](segments * 4)
        self.meta = ctx.enqueue_create_buffer[.uint32](segments * 4)
        self.roots = ctx.enqueue_create_buffer[.uint32](words)
        self.host = HostWindow[.uint32](ctx, words)


def try_window(
    ctx: DeviceContext[],
    mut file: FileWindows,
    mut reader: Reader,
    packed: DeviceBuffer[DType.uint8],
    capacity: Int,
    used: Int,
    interval: Int64,
    mut ticks: List[Tick],
    mut stages: Stages,
    mut workspace: Optional[IndexScratch],
) raises -> Int:
    """Return zero without advancing the reader on any ambiguous segment."""
    var base = reader.pos
    var span = file.limit - base
    if span < 128 * 1024 or span > min(64 * 1024 * 1024, capacity * 256):
        return 0
    comptime stride = size_of[Packet]()
    var room = min(capacity, len(packed) // stride - used)
    if room <= 0:
        return 0
    var segments = span // STEP
    var n = len(file.view(base))
    var start = stages.now()
    var blocks = ceildiv(segments, THREADS)
    if not workspace or len(workspace.value().meta) < 4 * segments:
        workspace = IndexScratch(ctx, segments)
    ref scratch = workspace.value()
    var words = 4 * blocks + 2
    var roots = scratch.roots.create_sub_buffer[.uint32](0, words)
    var host = scratch.host.span()
    var dst = packed.create_sub_buffer[.uint8](used * stride, room * stride)
    # If record zero advances the scan, flag only later deadlines.
    # This avoids replaying every block in the first window on the CPU.
    # Nothing is committed until the complete index is verified.
    var first: Int64 = -1
    var threshold = reader.next_scan
    if interval > 0 and threshold != Int64.max:
        var bytes = file.view(base).unsafe_ptr()
        var ts = Int64(word(bytes, 0, False)) * 1_000_000 + Int64(
            word(bytes, 4, False)
        )
        if ts >= threshold and ts <= Int64.max - interval:
            first = ts
            threshold = ts + interval
    var raw = file.enqueue(base, n)
    start = stages.wait["index_setup"](ctx, start)
    try:
        comptime for retry in range(2):
            ctx.enqueue_function[inspect_segments[Bool(retry)]](
                raw,
                scratch.offsets,
                scratch.guesses,
                scratch.meta if retry else scratch.guesses,
                UInt32(n),
                UInt32(span // segments),
                UInt32(span % segments),
                UInt32(segments),
                threshold,
                grid_dim=blocks,
                block_dim=THREADS,
            )
        ctx.enqueue_function[join_segments](
            scratch.meta,
            roots,
            UInt32(segments),
            grid_dim=blocks,
            block_dim=THREADS,
        )
        ctx.enqueue_function[rank_blocks](
            roots,
            UInt32(blocks),
            UInt32(min(room, segments * SLOTS)),
            grid_dim=1,
            block_dim=THREADS,
        )
        start = stages.wait["inspect"](ctx, start)
        ctx.enqueue_function[decode_segments](
            raw,
            scratch.offsets,
            scratch.meta,
            roots,
            dst,
            UInt32(segments),
            reader.limit,
            reader.length_flags(),
            grid_dim=ceildiv(segments * SLOTS, THREADS),
            block_dim=THREADS,
        )
        start = stages.wait["decode"](ctx, start)
        ctx.enqueue_copy(host.unsafe_ptr(), roots)
        start = stages.wait["copy_meta"](ctx, start)
        file.prepare_next()
        _ = stages.lap["read"](start)
    finally:
        # Join the transfer and all earlier work before reading host or
        # allowing either allocation to be reused, even on failure.
        file.synchronize()
    start = stages.now()
    var total = Int(host[4 * blocks])
    if not total:
        _ = stages.lap["verify"](start)
        return 0
    # Commit only after every boundary and destination has been checked.
    # Replay flagged stripes in capture order. Timestamps can go backwards
    # and failed packet decodes still participate in expiration.
    var p = file.view(base).unsafe_ptr()
    if first >= 0:
        ticks.append(Tick(used, first))
        reader.next_scan = threshold
    if host[4 * blocks + 1]:
        var end = 0
        var prefix = 0
        for i in range(blocks):
            var top = Int(host[4 * i + 1])
            if host[i * 4 + 3]:
                var j = end
                for k in range(prefix, top):
                    var ts = Int64(word(p, j, False)) * 1_000_000 + Int64(
                        word(p, j + 4, False)
                    )
                    if ts >= reader.next_scan:
                        ticks.append(Tick(used + k, ts))
                        reader.next_scan = ts + interval
                    j += 16 + Int(word(p, j + 8, False))
            end = Int(host[4 * i])
            prefix = top
    var last = Int(host[blocks * 4 - 2])
    reader.last = Int64(word(p, last, False)) * 1_000_000 + Int64(
        word(p, last + 4, False)
    )
    reader.pos += Int(host[4 * blocks - 4])
    _ = stages.lap["verify"](start)
    return total
