"""Index a dense classic-pcap window in parallel on the accelerator."""

from std.math import ceildiv
from std.sys import size_of
from max.gpu import WARP_SIZE, global_idx, thread_idx, block_idx
from max.gpu.primitives import block
from max.gpu.host import DeviceContext, DeviceBuffer
from flywheel import FileWindows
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
            while pos < stop and not plausible(data, pos, Int(size)):
                pos += 1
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


def decode_segments(
    data: Bytes,
    offsets: Input,
    meta: Input,
    starts: Input,
    output: MutableBytes,
    segments: UInt32,
    snap: UInt32,
    length_flags: UInt32,
):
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
        Int(starts.unsafe_offset(i // THREADS)[])
        + Int(meta.unsafe_offset(4 * i)[])
        + lane
    )
    output.unsafe_bitcast[Packet]().unsafe_offset(j)[] = decode(data, frame)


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
) raises -> Int:
    """Return zero without advancing the reader on any ambiguous segment."""
    var base = reader.pos
    var span = file.limit - base
    if span < 128 * 1024 or span > min(64 * 1024 * 1024, capacity * 256):
        return 0
    var segments = span // STEP
    var n = len(file.view(base))
    var start = stages.now()
    var raw = file.enqueue(base, n)
    var offsets = ctx.enqueue_create_buffer[DType.uint32](segments * SLOTS)
    var guesses = ctx.enqueue_create_buffer[DType.uint32](segments * 4)
    var meta = ctx.enqueue_create_buffer[DType.uint32](segments * 4)
    var blocks = ceildiv(segments, THREADS)
    var roots = ctx.enqueue_create_buffer[DType.uint32](blocks * 4)
    var host = List[UInt32](unsafe_uninit_length=blocks * 4)
    start = stages.wait["index_setup"](ctx, start)
    comptime for retry in range(2):
        ctx.enqueue_function[inspect_segments[Bool(retry)]](
            raw,
            offsets,
            guesses,
            meta if retry else guesses,
            UInt32(n),
            UInt32(span // segments),
            UInt32(span % segments),
            UInt32(segments),
            reader.next_scan,
            grid_dim=blocks,
            block_dim=THREADS,
        )
    ctx.enqueue_function[join_segments](
        meta, roots, UInt32(segments), grid_dim=blocks, block_dim=THREADS
    )
    start = stages.wait["inspect"](ctx, start)
    file.prepare_next()
    start = stages.lap["read"](start)
    ctx.enqueue_copy(host.unsafe_ptr(), roots)
    ctx.synchronize()
    start = stages.lap["copy_meta"](start)
    var total = 0
    for i in range(blocks):
        if host[i * 4 + 3] == 2:
            _ = stages.lap["verify"](start)
            return 0
        total += Int(host[i * 4 + 1])
    comptime stride = size_of[Packet]()
    if total > capacity or (used + total) * stride > len(packed):
        return 0

    # Commit only after every boundary and destination has been checked.
    # A clock can move backwards. Replay each flagged stripe in capture
    # order, including records that will fail the packet decoder.
    var p = file.view(base).unsafe_ptr()
    var end = 0
    var prefix = 0
    for i in range(blocks):
        var count = Int(host[i * 4 + 1])
        if host[i * 4 + 3]:
            var j = end
            for k in range(count):
                var ts = Int64(word(p, j, False)) * 1_000_000 + Int64(
                    word(p, j + 4, False)
                )
                if ts >= reader.next_scan:
                    ticks.append(Tick(used + prefix + k, ts))
                    reader.next_scan = ts + interval
                j += 16 + Int(word(p, j + 8, False))
        end = Int(host[4 * i])
        host[i] = UInt32(prefix)
        prefix += count
    var last = Int(host[blocks * 4 - 2])
    reader.last = Int64(word(p, last, False)) * 1_000_000 + Int64(
        word(p, last + 4, False)
    )
    reader.pos += end
    start = stages.lap["verify"](start)
    var starts = ctx.enqueue_create_buffer[DType.uint32](blocks)
    var dst = packed.create_sub_buffer[DType.uint8](
        used * stride, total * stride
    )
    try:
        ctx.enqueue_copy(starts, host.unsafe_ptr())
        ctx.enqueue_function[decode_segments](
            raw,
            offsets,
            meta,
            starts,
            dst,
            UInt32(segments),
            reader.limit,
            reader.length_flags(),
            grid_dim=ceildiv(segments * SLOTS, THREADS),
            block_dim=THREADS,
        )
    finally:
        file.synchronize()
        _ = host^
    _ = stages.lap["decode"](start)
    return total
