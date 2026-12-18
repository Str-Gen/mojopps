"""Stable bidirectional ownership and projection of capture-wide scan indices."""

from std.math import ceildiv
from std.sys import size_of
from max.gpu import WARP_SIZE, block_idx, global_idx, thread_idx
from max.gpu.host import DeviceContext
from max.gpu.primitives import block
from capture import Tick
from exchange import Buffer, Partner
from group import Bytes, MutableBytes, Input, Output
from packet import Packet

comptime _WIDTH = 4 * WARP_SIZE
comptime _STRIPE = _WIDTH * _WIDTH
comptime _RECORD = size_of[Packet]()


@inline(.always)
def _owner(p: Packet) -> UInt32:
    # Preserve invalid frames on device zero. Neither reducer consumes
    # their payload but they still advance the original capture clock.
    return p.fingerprint() >> 31 if p.kind else 0


def _count(data: Bytes, counts: Output, n: UInt32):
    var i = global_idx.x
    var dest: UInt32 = 0
    if i < Int(n):
        dest = _owner(data.unsafe_bitcast[Packet]().unsafe_offset(i)[])
    var total = block.sum[block_size=_WIDTH, broadcast=False](dest)
    if thread_idx.x == 0:
        counts.unsafe_offset(block_idx.x)[] = total


def _prefix(counts: Output, stripes: Output, n: UInt32):
    # A stripe contains _WIDTH blocks. Every lane, including padding in
    # the last stripe, must participate in the block collective.
    var i = global_idx.x
    var dest: UInt32 = 0
    if i < Int(n):
        dest = counts.unsafe_offset(i)[]
    var end = block.prefix_sum[block_size=_WIDTH](dest)
    if i < Int(n):
        counts.unsafe_offset(i)[] = end - dest
    if thread_idx.x == _WIDTH - 1:
        stripes.unsafe_offset(block_idx.x)[] = end


def _project(
    data: Bytes, blocks: Input, stripes: Input, indices: Output, n: UInt32
):
    """Count records sent to device one strictly before each scan."""
    var t = global_idx.x
    if t >= Int(n):
        return
    var i = Int(indices.unsafe_offset(t)[])
    var before = (
        blocks.unsafe_offset(i // _WIDTH)[]
        + stripes.unsafe_offset(i // _STRIPE)[]
    )
    # SAFETY: every scan fires before a real frame. Only its partial
    # block is missing from the two levels of exclusive prefix sums.
    var packets = data.unsafe_bitcast[Packet]()
    for j in range(i - i % _WIDTH, i):
        before += _owner(packets.unsafe_offset(j)[])
    indices.unsafe_offset(t)[] = before


def _scatter(
    data: Bytes,
    blocks: Input,
    stripes: Input,
    scratch: MutableBytes,
    base: UInt32,
    n: UInt32,
    local_count: UInt32,
):
    var j = global_idx.x
    var i = Int(base) + j
    var p = Packet()
    var dest: UInt32 = 0
    if j < Int(n):
        p = data.unsafe_bitcast[Packet]().unsafe_offset(i)[]
        dest = _owner(p)
    var rank = block.prefix_sum[block_size=_WIDTH, exclusive=True](dest)
    if j >= Int(n):
        return
    # SAFETY: ranks increase in input order within each output. The first
    # local_count entries stay on device zero, the remainder go to its peer.
    rank += blocks.unsafe_offset(i // _WIDTH)[]
    rank += (
        stripes.unsafe_offset(i // _STRIPE)[]
        - stripes.unsafe_offset(Int(base) // _STRIPE)[]
    )
    var dst = local_count + rank if dest else UInt32(j) - rank
    scratch.unsafe_bitcast[Packet]().unsafe_offset(Int(dst))[] = p


@fieldwise_init
struct Owners(Movable):
    var other: Buffer
    var first_ticks: List[Tick]
    var second_ticks: List[Tick]


def partition(
    ctx: DeviceContext[],
    partner: Partner,
    packets: Buffer,
    n: Int,
    ticks: List[Tick],
    available: Int,
) raises -> Optional[Owners]:
    """Pack local records in place and send only the remote owner's records.

    No packet bytes change until the plan and all bounds are known. With
    insufficient scratch or only one owner, return None with the original
    store intact. Output is never published here.
    """
    var nblocks = ceildiv(n, _WIDTH)
    var nstripes = ceildiv(n, _STRIPE)
    var space = (
        available - (nblocks + nstripes + len(ticks)) * size_of[UInt32]()
    )
    var tile = min(nstripes, min(256 << 20, space) // (_STRIPE * _RECORD))
    if tile < 1:
        return None
    var blocks = ctx.enqueue_create_buffer[.uint32](nblocks)
    var stripes = ctx.enqueue_create_buffer[.uint32](nstripes)
    ctx.enqueue_function[_count](
        packets, blocks, UInt32(n), grid_dim=nblocks, block_dim=_WIDTH
    )
    ctx.enqueue_function[_prefix](
        blocks, stripes, UInt32(nblocks), grid_dim=nstripes, block_dim=_WIDTH
    )
    # The host only scans the roots (one word per _STRIPE records) and
    # uses them to bound the allocation and the individual transfer sizes.
    var starts = List[UInt32](unsafe_uninit_length=nstripes + 1)
    ctx.enqueue_copy(starts.unsafe_ptr(), stripes)
    ctx.synchronize()
    var total: UInt32 = 0
    for i in range(nstripes):
        var value = starts[i]
        starts[i] = total
        total += value
    starts[nstripes] = total
    if not total or Int(total) == n:
        return None
    var indices = List[UInt32](capacity=len(ticks))
    for tick in ticks:
        indices.append(UInt32(tick.index))
    var positions = ctx.enqueue_create_buffer[.uint32](len(ticks))
    try:
        ctx.enqueue_copy(stripes, starts.unsafe_ptr())
        if len(ticks):
            ctx.enqueue_copy(positions, indices.unsafe_ptr())
            ctx.enqueue_function[_project](
                packets,
                blocks,
                stripes,
                positions,
                UInt32(len(ticks)),
                grid_dim=ceildiv(len(ticks), _WIDTH),
                block_dim=_WIDTH,
            )
            ctx.enqueue_copy(indices.unsafe_ptr(), positions)
    finally:
        ctx.synchronize()
    var first = List[Tick](capacity=len(ticks))
    var second = List[Tick](capacity=len(ticks))
    for i in range(len(ticks)):
        var sent = Int(indices[i])
        first.append(Tick(ticks[i].index - sent, ticks[i].ts))
        second.append(Tick(sent, ticks[i].ts))
    var other = partner.ctx.enqueue_create_buffer[.uint8](Int(total) * _RECORD)
    var tmp = ctx.enqueue_create_buffer[.uint8](
        min(n, tile * _STRIPE) * _RECORD
    )
    for begin in range(0, nstripes, tile):
        var end = min(begin + tile, nstripes)
        var base = begin * _STRIPE
        var count = min(n, end * _STRIPE) - base
        var sent = Int(starts[begin])
        var remote = Int(starts[end]) - sent
        var local = count - remote
        ctx.enqueue_function[_scatter](
            packets,
            blocks,
            stripes,
            tmp,
            UInt32(base),
            UInt32(count),
            UInt32(local),
            grid_dim=ceildiv(count, _WIDTH),
            block_dim=_WIDTH,
        )
        # The local prefix ends at or before this tile's end. It cannot
        # clobber future input. Both copies finish before tmp is reused.
        if local:
            ctx.enqueue_copy(
                packets.create_sub_buffer[.uint8](
                    (base - sent) * _RECORD, local * _RECORD
                ),
                tmp.create_sub_buffer[.uint8](0, local * _RECORD),
            )
        if remote:
            partner.send(
                ctx,
                tmp.create_sub_buffer[.uint8](
                    local * _RECORD, remote * _RECORD
                ),
                other.create_sub_buffer[.uint8](
                    sent * _RECORD, remote * _RECORD
                ),
            )
    ctx.synchronize()
    return Owners(other^, first^, second^)
