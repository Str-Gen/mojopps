"""Measure useful bytes and operations with native kernels and concurrent devices."""

from std.atomic import Atomic
from std.math import ceildiv
from std.sys import argv, simd_width_of
from std.time import perf_counter
from max.algorithm import parallelize
from max.gpu import WARP_SIZE, global_idx, thread_idx
from max.gpu.host import DeviceBuffer, DeviceContext, HostBuffer
from max.gpu.primitives import block

comptime _THREADS = WARP_SIZE * 8
comptime _WORDS = 1 << 27
comptime _MASK = _WORDS - 1
comptime _INPUT = ImmPointer[UInt32, ImmUntrackedOrigin]
comptime _OUTPUT = MutPointer[UInt32, MutUntrackedOrigin]


def _permute(i: UInt32) -> UInt32:
    # Each step is invertible modulo 2**27. Scatter has no data races.
    var h = (i * 0x9E3779B1) & _MASK
    return ((h ^ (h >> 13)) * 0x85EBCA77) & _MASK


def _work[op: StaticString](src: _INPUT, dst: _OUTPUT):
    var i = global_idx.x
    # SAFETY: exact grids cover power-of-two allocations with aligned vectors.
    comptime if op == "read":
        var v = src.unsafe_load[width=4, alignment=16](4 * i)
        var s = block.sum[block_size=_THREADS, broadcast=False](v.reduce_add())
        if thread_idx.x == 0:
            dst.unsafe_offset(i // _THREADS)[] = s
    elif op == "write":
        dst.unsafe_store[width=4, alignment=16](
            4 * i, SIMD[.uint32, 4](UInt32(i + 1))
        )
    elif op == "transform":
        var v = src.unsafe_load[width=4, alignment=16](4 * i)
        dst.unsafe_store[width=4, alignment=16](4 * i, v + 1)
    elif op == "gather":
        dst.unsafe_offset(i)[] = src.unsafe_offset(Int(_permute(UInt32(i))))[]
    elif op == "scatter":
        dst.unsafe_offset(Int(_permute(UInt32(i))))[] = src.unsafe_offset(i)[]
    elif op == "atomic":
        _ = Atomic[UInt32].fetch_add(dst.unsafe_offset(i), 1)
    elif op == "hot":
        _ = Atomic[UInt32].fetch_add(dst, 1)
    elif op == "warp":
        _ = Atomic[UInt32].fetch_add(dst.unsafe_offset(i // WARP_SIZE), 1)
    else:
        comptime assert op == "launch"
        if not i:
            dst[] = 1


def _sample(
    name: StaticString,
    trial: Int,
    seconds: Float64,
    iterations: Int,
    count: Int,
    volume: Int,
):
    if trial:
        print(
            name,
            trial,
            seconds / Float64(iterations),
            Float64(count * iterations) / seconds / 1e9,
            Float64(volume * iterations) / seconds / 1e9,
        )


def _host(workers: Int) raises:
    comptime width = simd_width_of[DType.uint32]()
    var src = List[UInt32](length=_WORDS, fill=17)
    var dst = List[UInt32](length=_WORDS, fill=0)
    var x = src.unsafe_ptr()
    var y = dst.unsafe_ptr()

    def copy(w: Int) {imm}:
        # SAFETY: workers split the vector range into non-overlapping slices.
        for j in range(
            (_WORDS // width) * w // workers,
            (_WORDS // width) * (w + 1) // workers,
        ):
            y.unsafe_store[width=width](
                j * width, x.unsafe_load[width=width](j * width) + 1
            )

    for trial in range(6):
        var start = perf_counter()
        parallelize(copy, workers, workers)
        _sample("host", trial, perf_counter() - start, 1, _WORDS, _WORDS * 8)
    for value in dst:
        if value != 18:
            raise Error("host copy failed")
    _ = src^


def _expected(op: StaticString, runs: Int, count: Int) -> Int:
    if op == "read":
        return 17 * _THREADS * 4
    if op == "write" or op == "launch":
        return 1
    if op == "transform":
        return 18
    if op == "atomic":
        return runs
    if op == "warp":
        return runs * WARP_SIZE
    if op == "hot":
        return runs * count
    return 17


@fieldwise_init
struct Interval(TrivialRegisterPassable):
    var begin: Float64
    var end: Float64


struct Streams(Movable):
    """Every participant owns its queues and allocations."""

    var ctx: DeviceContext[]
    var second: DeviceContext[]
    var a: DeviceBuffer[.uint32]
    var b: DeviceBuffer[.uint32]
    var c: DeviceBuffer[.uint32]
    var p: HostBuffer[.uint32]
    var q: HostBuffer[.uint32]

    def __init__(out self, index: Int) raises:
        self.ctx = DeviceContext(index)
        self.second = DeviceContext(index)
        self.a = self.ctx.enqueue_create_buffer[.uint32](_WORDS)
        self.b = self.ctx.enqueue_create_buffer[.uint32](_WORDS)
        self.p = self.ctx.enqueue_create_host_buffer[.uint32](_WORDS)
        # Independent streams must also own independent allocations. Reusing
        # a across contexts orders the copies and defeats full-duplex overlap.
        self.c = self.second.enqueue_create_buffer[.uint32](_WORDS)
        self.c.enqueue_fill(19)
        self.q = self.second.enqueue_create_host_buffer[.uint32](_WORDS)
        self.a.enqueue_fill(17)
        self.b.enqueue_fill(0)
        self.ctx.enqueue_copy(self.p, self.a)
        self.ctx.synchronize()
        self.second.synchronize()

    def prepare(self) raises:
        self.b.enqueue_fill(0)
        self.ctx.synchronize()

    def measure[
        op: StaticString, count: Int, runs: Int, width: Int, link: Bool
    ](self) raises -> Interval:
        var start = perf_counter()
        for _ in range(runs):
            comptime if op == "sync":
                self.ctx.synchronize()
            elif op == "copy":
                self.ctx.enqueue_copy(self.b, self.a)
            elif link:
                comptime if op != "d2h":
                    self.ctx.enqueue_copy(self.b, self.p)
                comptime if op != "h2d":
                    self.second.enqueue_copy(self.q, self.c)
            else:
                self.ctx.enqueue_function[_work[op]](
                    self.a,
                    self.b,
                    grid_dim=ceildiv(count, width * _THREADS),
                    block_dim=_THREADS,
                )
        self.ctx.synchronize()
        comptime if link:
            self.second.synchronize()
        return Interval(start, perf_counter())

    def check[op: StaticString, runs: Int, count: Int](self) raises:
        comptime if op == "d2h" or op == "duplex":
            if self.q[0] != 19 or self.q[_WORDS - 1] != 19:
                raise Error("download failed")
        comptime if op != "sync" and op != "d2h":
            comptime expected = _expected(op, runs, count)
            var first: UInt32 = 0
            self.ctx.enqueue_copy(
                Pointer(to=first), self.b.create_sub_buffer[.uint32](0, 1)
            )
            self.ctx.synchronize()
            if first != UInt32(expected):
                raise Error(t"unexpected {op} result {first}")


def main() raises:
    var args = argv()
    if len(args) != 3:
        raise Error("usage: ceilings host workers | gpu|pair|loopback ordinal")
    var index = Int(args[2])
    if args[1] == "host":
        if index < 1 or index > 256:
            raise Error("invalid worker count")
        return _host(index)
    var paired = args[1] == "pair" or args[1] == "loopback"
    if not paired and args[1] != "gpu":
        raise Error("expected host, gpu, pair or loopback")
    var lanes = List[Streams](capacity=2)
    lanes.append(Streams(index))
    if paired:
        lanes.append(Streams(index + Int(args[1] == "pair")))
    comptime operations: Array[StaticString, 14] = [
        "read",
        "write",
        "transform",
        "copy",
        "gather",
        "scatter",
        "atomic",
        "warp",
        "hot",
        "launch",
        "sync",
        "h2d",
        "d2h",
        "duplex",
    ]
    comptime for index_op in range(len(operations)):
        comptime op = operations[index_op]
        comptime latency = op == "launch" or op == "sync"
        comptime link = op == "h2d" or op == "d2h" or op == "duplex"
        comptime atomic = op == "atomic" or op == "warp" or op == "hot"
        comptime count = 1 if latency else (
            (1 << 22) if op == "hot" else _WORDS
        )
        comptime width = 4 if op == "read" or op == "write" or op == "transform" else 1
        comptime runs = 1000 if latency else (
            16 if width == 4 or op == "copy" else 3
        )
        comptime dual = op == "copy" or op == "transform" or op == "gather" or op == "scatter" or op == "duplex"
        comptime volume = 0 if latency or atomic else count * (8 if dual else 4)
        for trial in range(6):
            lanes[0].prepare()
            if not paired:
                var t = lanes[0].measure[op, count, runs, width, link]()
                _sample(op, trial, t.end - t.begin, runs, count, volume)
            else:
                lanes[1].prepare()
                var results = List[Interval](length=2, fill=Interval(0, 0))
                var dest = results.unsafe_ptr()
                var streams = lanes.unsafe_ptr()

                def submit(worker: Int) {imm}:
                    # SAFETY: disjoint queues and result slots. The join
                    # completes before either pointer may be invalidated.
                    try:
                        ref device = streams.unsafe_offset(worker)[]
                        dest.unsafe_offset(worker)[] = device.measure[
                            op, count, runs, width, link
                        ]()
                    except:
                        pass

                parallelize(submit, 2, 2)
                var u = results[0]
                var v = results[1]
                if u.end == 0 or v.end == 0:
                    raise Error(t"failed paired operation {op}")
                var elapsed = max(u.end, v.end) - min(u.begin, v.begin)
                var overlap = max(
                    0.0, min(u.end, v.end) - max(u.begin, v.begin)
                )
                if trial:
                    print(
                        args[1],
                        op,
                        trial,
                        elapsed / Float64(runs),
                        Float64(2 * runs * count) / elapsed / 1e9,
                        Float64(2 * runs * volume) / elapsed / 1e9,
                        (u.end - u.begin) / Float64(runs),
                        (v.end - v.begin) / Float64(runs),
                        overlap / elapsed,
                    )
                lanes[1].check[op, runs, count]()
            lanes[0].check[op, runs, count]()
