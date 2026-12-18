"""Index a dense classic-pcap window in parallel on the accelerator."""

from std.math import ceildiv
from std.sys import size_of
from max.gpu import WARP_SIZE, global_idx
from max.gpu.host import DeviceContext, DeviceBuffer
from flywheel import FileWindows
from profile import Stages
from capture import Frame, Reader, MAX_SNAP, word, plausible
from packet import Packet, decode
from group import Bytes, MutableBytes, Input, Output

# Two warps per segment at decode. Short or empty records can exhaust
# this allotment, in which case the host re-reads the unchanged window.
comptime SLOTS = 2 * WARP_SIZE
comptime STEP = 32 * SLOTS
comptime THREADS = 2 * SLOTS


def inspect_segments(
    data: Bytes,
    offsets: Output,
    meta: Output,
    size: UInt32,
    span: UInt32,
    segments: UInt32,
    next_scan: Int64,
):
    var i = global_idx.x
    if i >= Int(segments):
        return
    var pos = i * STEP
    var stop = Int(span) if i + 1 == Int(segments) else pos + STEP
    # SAFETY: every segment owns four metadata words. A zero count
    # rejects the entire window before any packet can be published.
    var dst = meta.unsafe_offset(i * 4)
    dst.unsafe_store[width=4](SIMD[DType.uint32, 4](0))
    if i:
        while pos < stop and not plausible(data, pos, Int(size)):
            pos += 1
    var start = pos
    var count = 0
    var last = 0
    while pos < stop:
        if pos + 16 > Int(size) or count == SLOTS:
            return
        var cap = word(data, pos + 8, False)
        var frac = word(data, pos + 4, False)
        var ts = Int64(word(data, pos, False)) * 1_000_000 + Int64(frac)
        # Reuse the host's ordered tick logic whenever a scan is due.
        if cap > MAX_SNAP or frac >= 1_000_000 or ts >= next_scan:
            return
        offsets.unsafe_offset(count * Int(segments) + i)[] = UInt32(pos)
        last = pos
        pos += 16 + Int(cap)
        count += 1
    if pos <= Int(size):
        dst.unsafe_store[width=4](
            SIMD[DType.uint32, 4](
                UInt32(start), UInt32(pos), UInt32(count), UInt32(last)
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
    var frame = Frame(ts, UInt32(p + 16), min(snap, cap))
    var j = Int(starts.unsafe_offset(i)[]) + lane
    output.unsafe_bitcast[Packet]().unsafe_offset(j)[] = decode(data, frame)


def try_window(
    ctx: DeviceContext[],
    mut file: FileWindows,
    mut reader: Reader,
    packed: DeviceBuffer[DType.uint8],
    capacity: Int,
    used: Int,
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
    var meta = ctx.enqueue_create_buffer[DType.uint32](segments * 4)
    var host = List[UInt32](unsafe_uninit_length=segments * 4)
    start = stages.wait["index_setup"](ctx, start)
    ctx.enqueue_function[inspect_segments](
        raw,
        offsets,
        meta,
        UInt32(n),
        UInt32(span),
        UInt32(segments),
        reader.next_scan,
        grid_dim=ceildiv(segments, THREADS),
        block_dim=THREADS,
    )
    start = stages.wait["inspect"](ctx, start)
    file.prepare_next()
    start = stages.lap["read"](start)
    ctx.enqueue_copy(host.unsafe_ptr(), meta)
    ctx.synchronize()
    start = stages.lap["copy_meta"](start)
    var total = 0
    var end = 0
    for i in range(segments):
        if not host[i * 4 + 2] or Int(host[i * 4]) != end:
            _ = stages.lap["verify"](start)
            return 0
        end = Int(host[i * 4 + 1])
        # Pack prefix sums over metadata already checked.
        host[i] = UInt32(total)
        total += Int(host[i * 4 + 2])
    start = stages.lap["verify"](start)
    comptime stride = size_of[Packet]()
    if total > capacity or (used + total) * stride > len(packed):
        return 0
    var last = Int(host[segments * 4 - 1])
    var starts = ctx.enqueue_create_buffer[DType.uint32](segments)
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
            grid_dim=ceildiv(segments * SLOTS, THREADS),
            block_dim=THREADS,
        )
    finally:
        file.synchronize()
        _ = host^
    var p = file.view(base).unsafe_ptr()
    reader.last = Int64(word(p, last, False)) * 1_000_000 + Int64(
        word(p, last + 4, False)
    )
    reader.pos += end
    _ = stages.lap["decode"](start)
    return total
