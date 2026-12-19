"""Check and time isolated or simultaneous transfers between two accelerators."""

from flywheel import DeviceLink
from std.math import ceildiv
from std.sys import argv
from std.time import perf_counter
from max.gpu import WARP_SIZE, global_idx
from max.gpu.host import DeviceContext, DeviceBuffer

comptime _BLOCK = 4 * WARP_SIZE


def _pattern(
    dst: MutPointer[UInt32, MutUntrackedOrigin], n: UInt32, seed: UInt32
):
    var i = global_idx.x
    if i < Int(n):
        # SAFETY: the launch covers n allocated words with one writer per word.
        dst.unsafe_offset(i)[] = UInt32(i) ^ seed


def _put(
    dst: MutPointer[UInt32, MutUntrackedOrigin],
    src: ImmPointer[UInt32, ImmUntrackedOrigin],
    n: UInt32,
):
    # SAFETY: peer access was enabled before allocation. Each worker
    # copies a disjoint vector and checks the final partial vector.
    var offset = global_idx.x * 4
    if offset + 4 <= Int(n):
        dst.unsafe_offset(offset).unsafe_store[width=4, alignment=16](
            src.unsafe_offset(offset).unsafe_load[width=4, alignment=16]()
        )
    else:
        for i in range(offset, Int(n)):
            dst.unsafe_offset(i)[] = src.unsafe_offset(i)[]


def _prepare(
    ctx: DeviceContext[], n: Int, seed: UInt32
) raises -> DeviceBuffer[DType.uint32]:
    var src = ctx.enqueue_create_buffer[.uint32](n)
    ctx.enqueue_function[_pattern](
        src, UInt32(n), seed, grid_dim=ceildiv(n, _BLOCK), block_dim=_BLOCK
    )
    return src^


def _check(buf: DeviceBuffer[DType.uint32], seed: UInt32) raises:
    with buf.map_to_host() as words:
        for i in range(len(buf)):
            if words[i] != UInt32(i) ^ seed:
                raise Error(t"wrong word at {i}")


def main() raises:
    var args = argv()
    if not 4 <= len(args) <= 7:
        raise Error(
            "usage: duplex peer|staged|ordered|put|link-peer|link-staged"
            "|link-serial|link-overlap"
            " word_count copies [stage_mib [second_device [trials]]]"
        )
    var method = args[1]
    var n = Int(args[2])
    var copies = Int(args[3])
    if not (0 < n <= 1 << 29 and 0 < copies <= 100000):
        raise Error("invalid transfer dimensions")
    var staged = method == "staged"
    var serial = method == "link-serial"
    var required = method == "link-overlap"
    var bounded = method == "link-staged" or serial or required
    var linked = bounded or method == "link-peer"
    if not bounded and len(args) > 4:
        raise Error("Only staged DeviceLink modes accept optional arguments")
    var window = Int(args[4]) if len(args) >= 5 else 16
    var ordinal = Int(args[5]) if len(args) >= 6 else 1
    var trials = Int(args[6]) if len(args) >= 7 else 5
    if not 0 <= trials <= 10000:
        raise Error("Invalid trial count")
    if not (1 <= window <= 4096 and ordinal >= 0):
        raise Error("Invalid staging window or second GPU")
    if (
        not staged
        and not linked
        and method != "peer"
        and method != "ordered"
        and method != "put"
    ):
        raise Error("unknown method")
    var a = DeviceContext(0)
    var b = DeviceContext(ordinal)
    var link: Optional[DeviceLink[.uint32]] = None
    if linked:
        link = DeviceLink[.uint32](
            a,
            b,
            method="staged" if bounded else "peer",
            window_bytes=window << 20,
            overlap=not serial,
        )
    elif not staged:
        if not (
            a.device().can_access_peer(b.device())
            and b.device().can_access_peer(a.device())
        ):
            raise Error("bidirectional peer access unavailable")
        # Only the put kernel dereferences remote pointers.
        if method == "put":
            a.enable_peer_access(b)
            b.enable_peer_access(a)
    var x = _prepare(a, n, 17)
    var y = _prepare(b, n, 39)
    var u = a.enqueue_create_buffer[.uint32](n)
    var v = b.enqueue_create_buffer[.uint32](n)
    var p = a.enqueue_create_host_buffer[.uint32](n if staged else 1)
    var q = b.enqueue_create_host_buffer[.uint32](n if staged else 1)
    # Both immutable sources are ready before any cross-stream reads.
    a.synchronize()
    b.synchronize()
    for direction in range(1, 4):
        var forward = direction & 1 != 0
        var backward = direction & 2 != 0
        for trial in range(trials + 1):
            u.enqueue_fill(0)
            v.enqueue_fill(0)
            a.synchronize()
            b.synchronize()
            var start = perf_counter()
            for _ in range(copies):
                if linked:
                    ref pair = link.value()
                    if direction == 3:
                        pair.exchange(x, y, u, v)
                    elif forward:
                        pair.send(x, v)
                    else:
                        pair.send(y, u)
                elif staged:
                    if forward:
                        a.enqueue_copy(p, x)
                    if backward:
                        b.enqueue_copy(q, y)
                    a.synchronize()
                    b.synchronize()
                    if forward:
                        b.enqueue_copy(v, p)
                    if backward:
                        a.enqueue_copy(u, q)
                    # Fence consumers before reusing either host buffer.
                    a.synchronize()
                    b.synchronize()
                elif method == "put":
                    # The source device executes the kernel and writes
                    # directly to the peer's allocation.
                    var blocks = ceildiv(n, _BLOCK * 4)
                    if forward:
                        a.enqueue_function[_put](
                            v, x, UInt32(n), grid_dim=blocks, block_dim=_BLOCK
                        )
                    if backward:
                        b.enqueue_function[_put](
                            u, y, UInt32(n), grid_dim=blocks, block_dim=_BLOCK
                        )
                elif method == "peer":
                    if forward:
                        b.enqueue_copy_no_cross_stream_sync(v, x)
                    if backward:
                        a.enqueue_copy_no_cross_stream_sync(u, y)
                else:
                    if forward:
                        b.enqueue_copy(v, x)
                    if backward:
                        a.enqueue_copy(u, y)
            a.synchronize()
            b.synchronize()
            var seconds = perf_counter() - start
            if forward:
                _check(v, 17)
            if backward:
                _check(u, 39)
            if trial:
                var volume = n * 4 * copies * (2 if direction == 3 else 1)
                print(
                    method,
                    direction,
                    trial,
                    volume,
                    seconds,
                    Float64(volume) / seconds / 1e9,
                )
    if linked:
        var expected = 2 * min(n * 4, window << 20) if bounded else 0
        if link.value().staged_bytes() != expected:
            raise Error("Unexpected pinned memory use")
        var slots = link.value().staging_slots()
        if (required and slots <= 1) or (serial and slots != 1):
            raise Error("Requested staging strategy did not run")
    # Keep sources and staging allocations alive through both queues' fences.
    _ = x^
    _ = y^
    _ = p^
    _ = q^
