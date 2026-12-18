"""Check cross-stream ordering and overlap independent work with peer DMA."""

from std.math import ceildiv
from std.sys import argv
from std.time import perf_counter
from max.gpu import WARP_SIZE, global_idx
from max.gpu.host import DeviceContext, DeviceBuffer
from duplex import _prepare, _check

comptime _THREADS = 4 * WARP_SIZE
comptime _Buffer = DeviceBuffer[DType.uint32]
comptime _Ptr = MutPointer[UInt32, MutUntrackedOrigin]


def _advance(p: _Ptr, n: UInt32):
    var i = global_idx.x
    if i < Int(n):
        # SAFETY: exactly one lane per allocated word.
        p.unsafe_offset(i)[] += 1


def _handoff[
    events: Bool
](
    sender: DeviceContext[],
    receiver: DeviceContext[],
    src: _Buffer,
    dst: _Buffer,
) raises:
    comptime if events:
        receiver.enqueue_wait_for(sender)
    else:
        sender.synchronize()
    # The next write to src is ordered after the reverse handoff.
    receiver.enqueue_copy_no_cross_stream_sync(dst, src)
    receiver.enqueue_function[_advance](
        dst,
        UInt32(len(dst)),
        grid_dim=ceildiv(len(dst), _THREADS),
        block_dim=_THREADS,
    )


def chain[
    events: Bool
](a: DeviceContext[], b: DeviceContext[], n: Int, copies: Int) raises:
    for trial in range(8):
        var x = _prepare(a, n, UInt32(trial))
        var y = b.enqueue_create_buffer[.uint32](n)
        a.synchronize()
        b.synchronize()
        var start = perf_counter()
        try:
            for _ in range(copies):
                _handoff[events](a, b, x, y)
                _handoff[events](b, a, y, x)
        finally:
            try:
                a.synchronize()
            finally:
                b.synchronize()
        var elapsed = perf_counter() - start
        # Each hop depends on the previous result. A dropped or reordered
        # increment is visible even if the last DMA succeeds.
        with x.map_to_host() as result:
            for i in range(n):
                if result[i] != UInt32(i ^ trial) + UInt32(2 * copies):
                    raise Error(t"wrong counter at {i}")
        if trial:
            print(
                "chain",
                Int(events),
                trial,
                elapsed,
                elapsed * 1e6 / Float64(2 * copies),
            )


def _mix(var value: UInt32, rounds: UInt32) -> UInt32:
    for _ in range(Int(rounds)):
        value = (value ^ (value >> 16)) * 0x7FEB352D
    return value


def _compute(dst: _Ptr, n: UInt32, rounds: UInt32):
    var i = global_idx.x
    if i < Int(n):
        # SAFETY: each lane writes its own word.
        dst.unsafe_offset(i)[] = _mix(UInt32(i), rounds)


def _verify(buf: _Buffer, expected: List[UInt32]) raises:
    with buf.map_to_host() as observed:
        for i in range(len(expected)):
            if observed[i] != expected[i]:
                raise Error(t"wrong transform at {i}")


def overlap(
    a: DeviceContext[], b: DeviceContext[], n: Int, copies: Int, rounds: UInt32
) raises:
    # Each context owns its default stream. All work buffers have exactly
    # one owner. Only immutable source data crosses devices.
    var c = DeviceContext(Int(a.device().id))
    var d = DeviceContext(Int(b.device().id))
    var x = _prepare(a, n, 17)
    var y = _prepare(b, n, 39)
    var u = a.enqueue_create_buffer[.uint32](n)
    var v = b.enqueue_create_buffer[.uint32](n)
    var p = c.enqueue_create_buffer[.uint32](n)
    var q = d.enqueue_create_buffer[.uint32](n)
    var reference = List[UInt32](unsafe_uninit_length=n)
    for i in range(n):
        reference[i] = _mix(UInt32(i), rounds)
    var blocks = ceildiv(n, _THREADS)

    for trial in range(8):
        for offset in range(4):
            var mode = (trial + offset) % 4
            var compute = mode != 0
            var transfer = mode != 1
            u.enqueue_fill(0)
            v.enqueue_fill(0)
            p.enqueue_fill(0)
            q.enqueue_fill(0)
            a.synchronize()
            b.synchronize()
            c.synchronize()
            d.synchronize()
            var start = perf_counter()
            try:
                if compute:
                    for _ in range(copies):
                        c.enqueue_function[_compute](
                            p,
                            UInt32(n),
                            rounds,
                            grid_dim=blocks,
                            block_dim=_THREADS,
                        )
                        d.enqueue_function[_compute](
                            q,
                            UInt32(n),
                            rounds,
                            grid_dim=blocks,
                            block_dim=_THREADS,
                        )
                if mode == 2:
                    c.synchronize()
                    d.synchronize()
                if transfer:
                    for _ in range(copies):
                        a.enqueue_copy_no_cross_stream_sync(u, y)
                        b.enqueue_copy_no_cross_stream_sync(v, x)
            finally:
                # Drain both remote readers, including partial enqueue.
                try:
                    a.synchronize()
                finally:
                    b.synchronize()
                c.synchronize()
                d.synchronize()
            var elapsed = perf_counter() - start
            if transfer:
                _check(u, 39)
                _check(v, 17)
            if compute:
                _verify(p, reference)
                _verify(q, reference)
            if trial:
                print("overlap", mode, trial, elapsed, 2 * n * 4 * copies)
    _ = x^
    _ = y^


def main() raises:
    var args = argv()
    if len(args) != 6:
        raise Error(
            "usage: overlap fence|events|work second_device words copies rounds"
        )
    var method = args[1]
    var second = Int(args[2])
    var n = Int(args[3])
    var copies = Int(args[4])
    var rounds = Int(args[5])
    if not (
        0 <= second <= 1
        and 0 < n <= 1 << 28
        and 0 < copies <= 100000
        and 0 < rounds <= 4096
    ):
        raise Error("invalid probe dimensions")
    var a = DeviceContext(0)
    var b = DeviceContext(second)
    if second and not (
        a.device().can_access_peer(b.device())
        and b.device().can_access_peer(a.device())
    ):
        raise Error("bidirectional peer access unavailable")
    print(
        "devices",
        a.device().id,
        b.device().id,
        "words",
        n,
        "copies",
        copies,
        "rounds",
        rounds,
    )
    if method == "events":
        chain[True](a, b, n, copies)
    elif method == "fence":
        chain[False](a, b, n, copies)
    elif method == "work":
        overlap(a, b, n, copies, UInt32(rounds))
    else:
        raise Error("expected events, fence or work")
