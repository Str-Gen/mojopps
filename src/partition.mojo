"""Stable bidirectional ownership and projection of capture-wide scan indices."""

from std.math import ceildiv
from std.sys import size_of
from max.gpu import WARP_SIZE, block_idx, global_idx, thread_idx
from max.gpu.host import DeviceBuffer, DeviceContext
from max.gpu.primitives import block, warp
from capture import Tick
from exchange import Buffer, Link, Partner, exchange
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
    out0: MutableBytes,
    out1: MutableBytes,
    base: UInt32,
    n: UInt32,
    offset0: UInt32,
    offset1: UInt32,
):
    var j = global_idx.x
    var i = Int(base) + j
    var dest: UInt32 = 0
    if j < Int(n):
        var p = data.unsafe_bitcast[Packet]().unsafe_offset(i)[]
        dest = _owner(p)
    var rank = block.prefix_sum[block_size=_WIDTH, exclusive=True](dest)
    # SAFETY: all lanes participate, including padding. Only live lanes
    # read prefix data. Each record belongs to exactly one ordered output.
    var route: UInt32 = 0
    if j < Int(n):
        rank += blocks.unsafe_offset(i // _WIDTH)[]
        rank += (
            stripes.unsafe_offset(i // _STRIPE)[]
            - stripes.unsafe_offset(Int(base) // _STRIPE)[]
        )
        route = (offset1 + rank) | (1 << 31) if dest else offset0 + UInt32(
            j
        ) - rank

    scatter_records[False](data, out0, out1, base, n, route)


@inline(.always)
def scatter_records[
    filtered: Bool
](
    data: Bytes,
    out0: MutableBytes,
    out1: MutableBytes,
    base: UInt32,
    n: UInt32,
    route: UInt32,
):
    """Call from every lane, including padding. A filter may drop records."""
    var j = global_idx.x
    # Cooperate on one packet at a time in aligned vector pieces. In
    # particular, avoid issuing a separate peer store for every field.
    comptime vector = 4 * size_of[UInt32]()
    comptime lanes = _RECORD // vector
    comptime assert _RECORD % vector == 0 and WARP_SIZE % lanes == 0
    var lane = j % WARP_SIZE
    var part = (lane % lanes) * vector
    comptime for group in range(lanes):
        var from_lane = lane // lanes + group * (WARP_SIZE // lanes)
        var record = j - lane + from_lane
        var position = warp.shuffle_idx(route, UInt32(from_lane))
        if record < Int(n) and (not filtered or position != UInt32.max):
            var index = Int(position & 0x7FFFFFFF)
            var target = out1 if position >> 31 else out0
            var src = data.unsafe_offset(
                (Int(base) + record) * _RECORD + part
            ).unsafe_bitcast[UInt32]()
            var dst = target.unsafe_offset(
                index * _RECORD + part
            ).unsafe_bitcast[UInt32]()
            dst.unsafe_store[width=4, alignment=vector](
                src.unsafe_load[width=4, alignment=vector]()
            )


@fieldwise_init
struct Owners(Movable):
    var other: Buffer
    var first_ticks: List[Tick]
    var second_ticks: List[Tick]


@fieldwise_init
struct Routes(Movable):
    """One range's stable ranks and destination clocks."""

    var blocks: DeviceBuffer[.uint32]
    var stripes: DeviceBuffer[.uint32]
    var starts: List[UInt32]
    var first: List[Tick]
    var second: List[Tick]
    var size: Int
    var space: Int

    def right(self) -> Int:
        return Int(self.starts[len(self.starts) - 1])

    def left(self) -> Int:
        return self.size - self.right()

    def tile(self, begin: Int, width: Int) -> Tuple[Int, Int, Int, Int]:
        var end = min(begin + width, len(self.stripes))
        var base = begin * _STRIPE
        var count = min(self.size, end * _STRIPE) - base
        var sent = Int(self.starts[begin])
        var right = Int(self.starts[end]) - sent
        return base, count, sent, right

    def pack(
        self,
        ctx: DeviceContext[],
        packets: Buffer,
        out0: Buffer,
        out1: Buffer,
        base: Int,
        count: Int,
        offset0: Int,
        offset1: Int,
    ) raises:
        ctx.enqueue_function[_scatter](
            packets,
            self.blocks,
            self.stripes,
            out0,
            out1,
            UInt32(base),
            UInt32(count),
            UInt32(offset0),
            UInt32(offset1),
            grid_dim=ceildiv(count, _WIDTH),
            block_dim=_WIDTH,
        )


def prepare(
    ctx: DeviceContext[],
    packets: Buffer,
    n: Int,
    ticks: List[Tick],
    available: Int,
) raises -> Optional[Routes]:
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
    return Routes(blocks^, stripes^, starts^, first^, second^, n, space)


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
    var ranks = prepare(ctx, packets, n, ticks, available)
    if not ranks:
        return None
    var routes = ranks.take()
    var total = routes.right()
    if not total or total == n:
        return None
    var nstripes = len(routes.stripes)
    var tile = min(
        nstripes, min(256 << 20, routes.space) // (_STRIPE * _RECORD)
    )
    var other = partner.ctx.enqueue_create_buffer[.uint8](Int(total) * _RECORD)
    var tmp = ctx.enqueue_create_buffer[.uint8](
        min(n, tile * _STRIPE) * _RECORD
    )
    var link = partner.channel()
    for begin in range(0, nstripes, tile):
        var (base, count, sent, remote) = routes.tile(begin, tile)
        var local = count - remote
        routes.pack(ctx, packets, tmp, tmp, base, count, 0, local)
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
            link.send(
                tmp.create_sub_buffer[.uint8](
                    local * _RECORD, remote * _RECORD
                ),
                other.create_sub_buffer[.uint8](
                    sent * _RECORD, remote * _RECORD
                ),
            )
    ctx.synchronize()
    var first = List[Tick]()
    var second = List[Tick]()
    swap(routes.first, first)
    swap(routes.second, second)
    return Owners(other^, first^, second^)


@fieldwise_init
struct Stores(Movable):
    var first: Buffer
    var second: Buffer
    var footprint: Int
    var reused: Bool


def _reuse(
    ctx: DeviceContext[],
    partner: Partner,
    mut link: Link,
    packets0: Buffer,
    packets1: Buffer,
    a: Routes,
    b: Routes,
) raises -> Optional[Stores]:
    """Pack in opposite directions and exchange contiguous remote runs.

    Range A compacts its own keys to the front of its input, range B to
    the end. Once both finish, each has left room for the incoming keys
    exactly where they belong in file order. No peer can overwrite input
    still needed by the other device.
    """
    var n0 = a.left() + b.left()
    var n1 = a.right() + b.right()
    var first_bytes = n0 * _RECORD
    var second_bytes = n1 * _RECORD
    if first_bytes > len(packets0) or second_bytes > len(packets1):
        return None
    var send1 = a.right() * _RECORD
    var send0 = b.left() * _RECORD
    var space = min(a.space - send1, b.space - send0)
    var tile = min(128 << 20, space) // (_STRIPE * _RECORD)
    if tile < 1:
        return None
    var first = packets0.create_sub_buffer[.uint8](0, first_bytes)
    var second = packets1.create_sub_buffer[.uint8](
        len(packets1) - second_bytes, second_bytes
    )
    var to1 = ctx.enqueue_create_buffer[.uint8](send1)
    var to0 = partner.ctx.enqueue_create_buffer[.uint8](send0)
    var left = ctx.enqueue_create_buffer[.uint8](
        min(tile * _STRIPE, a.size) * _RECORD
    )
    var right = partner.ctx.enqueue_create_buffer[.uint8](
        min(tile * _STRIPE, b.size) * _RECORD
    )
    for j in range(0, max(len(a.stripes), len(b.stripes)), tile):
        if j < len(a.stripes):
            var (base, count, sent, remote) = a.tile(j, tile)
            a.pack(ctx, packets0, left, to1, base, count, 0, sent)
            # This destination ends no later than the end of the source
            # tile. Same-stream ordering protects the temporary allocation.
            var length = (count - remote) * _RECORD
            if length:
                ctx.enqueue_copy(
                    first.create_sub_buffer[.uint8](
                        (base - sent) * _RECORD, length
                    ),
                    left.create_sub_buffer[.uint8](0, length),
                )
        if j < len(b.stripes):
            var end = len(b.stripes) - j
            var width = min(end, tile)
            var (base, count, sent, local) = b.tile(end - width, width)
            b.pack(
                partner.ctx, packets1, to0, right, base, count, base - sent, 0
            )
            # Reverse tile order, preserve record order within each tile.
            # The destination starts at or after base in the original store.
            var length = local * _RECORD
            if length:
                partner.ctx.enqueue_copy(
                    second.create_sub_buffer[.uint8](
                        (a.right() + sent) * _RECORD, length
                    ),
                    right.create_sub_buffer[.uint8](0, length),
                )
    exchange(
        link,
        first,
        second,
        to1,
        to0,
        a.left() * _RECORD,
        send0,
        0,
        send1,
    )
    # Sub-buffers retain their full parent. Charge the planner for those
    # bytes, including any unused capacity at either end.
    return Stores(first^, second^, max(len(packets0), len(packets1)), True)


def _separate(
    ctx: DeviceContext[],
    partner: Partner,
    mut link: Link,
    packets0: Buffer,
    packets1: Buffer,
    a: Routes,
    b: Routes,
) raises -> Optional[Stores]:
    """Use separate destinations when skew or scratch prevents reuse."""
    var n0 = a.left() + b.left()
    var n1 = a.right() + b.right()
    var space = min(a.space - n0 * _RECORD, b.space - n1 * _RECORD)
    var tile = min(256 << 20, space) // (_STRIPE * _RECORD)
    if tile < 1:
        return None
    var first = ctx.enqueue_create_buffer[.uint8](n0 * _RECORD)
    var second = partner.ctx.enqueue_create_buffer[.uint8](n1 * _RECORD)
    var tmp0 = ctx.enqueue_create_buffer[.uint8](
        min(tile * _STRIPE, a.size) * _RECORD
    )
    var tmp1 = partner.ctx.enqueue_create_buffer[.uint8](
        min(tile * _STRIPE, b.size) * _RECORD
    )
    for begin in range(0, max(len(a.stripes), len(b.stripes)), tile):
        var offset0 = 0
        var offset1 = 0
        var send0 = 0
        var send1 = 0
        if begin < len(a.stripes):
            var (base, count, sent, remote) = a.tile(begin, tile)
            a.pack(ctx, packets0, first, tmp0, base, count, base - sent, 0)
            offset1 = sent
            send1 = remote
        if begin < len(b.stripes):
            var (base, count, sent, local) = b.tile(begin, tile)
            b.pack(
                partner.ctx,
                packets1,
                tmp1,
                second,
                base,
                count,
                0,
                a.right() + sent,
            )
            offset0 = a.left() + base - sent
            send0 = count - local
        exchange(
            link,
            first,
            second,
            tmp0,
            tmp1,
            offset0 * _RECORD,
            send0 * _RECORD,
            offset1 * _RECORD,
            send1 * _RECORD,
        )

    return Stores(first^, second^, max(n0, n1) * _RECORD, False)


@fieldwise_init
struct Split(Movable):
    var first: Buffer
    var second: Buffer
    var first_ticks: List[Tick]
    var second_ticks: List[Tick]
    var exchanged: Int
    var footprint: Int
    var reused: Bool


def distribute(
    ctx: DeviceContext[],
    partner: Partner,
    mut link: Link,
    packets0: Buffer,
    packets1: Buffer,
    var a: Routes,
    var b: Routes,
    allow_empty: Bool = False,
) raises -> Optional[Split]:
    """Pack local keys directly and exchange only the two remote prefixes.

    File order is range A followed by range B on both owners. Their final
    sizes are known before allocating or touching the source stores.
    """
    var n0 = a.left() + b.left()
    var n1 = a.right() + b.right()
    if (not allow_empty and min(n0, n1) < 1) or max(n0, n1) > 1 << 30:
        return None
    # A streaming tile may have no packets on one side. It still
    # supplies clock events and can close that owner's earlier flows.
    var stores: Optional[Stores] = None
    if n0 and n1:
        stores = _reuse(ctx, partner, link, packets0, packets1, a, b)
    if not stores:
        stores = _separate(ctx, partner, link, packets0, packets1, a, b)
    if not stores:
        return None
    var result = stores.take()
    # Project all scans even when a range contains no local packets.
    var left = a.left()
    var right = a.right()
    var ticks0 = List[Tick]()
    var ticks1 = List[Tick]()
    swap(a.first, ticks0)
    swap(a.second, ticks1)
    for tick in b.first:
        ticks0.append(Tick(tick.index + left, tick.ts))
    for tick in b.second:
        ticks1.append(Tick(tick.index + right, tick.ts))
    var bytes = (a.right() + b.left()) * _RECORD
    return Split(
        result.first.copy(),
        result.second.copy(),
        ticks0^,
        ticks1^,
        bytes,
        result.footprint,
        result.reused,
    )
