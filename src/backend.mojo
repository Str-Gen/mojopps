"""Batched backends over one checked frame index and one packet layout."""

from std.math import ceildiv
from max.gpu.host.info import try_default_accelerator_succeeds
from std.sys import size_of, simd_width_of
from schedule import distribute
from max.gpu import WARP_SIZE, global_idx
from max.gpu.host import DeviceContext, DeviceBuffer, default_accelerator
from capture import Frame
from flywheel import FileWindows
from exchange import Partner
from packet import Packet, decode

comptime GPU_ENABLED = try_default_accelerator_succeeds()
comptime LANES = simd_width_of[DType.uint32]()
# Detailed statistics require double precision. Keep decoding and integral
# reductions available even on accelerators without float64.
comptime GPU_FP64 = GPU_ENABLED and default_accelerator().stdlib_plugin.supports_float64


struct DecodePolicy(TrivialRegisterPassable):
    """Override the resident header gather heuristic for controlled trials."""

    var host: Bool
    var device: Bool

    def __init__(out self, name: StaticString = "auto") raises:
        self.host = name == "host"
        self.device = name == "device"
        if not self.host and not self.device and name != "auto":
            raise Error("Choose auto, host or device for GPU decode")


struct Staging[T: Copyable & Deinitable](Movable):
    """Private host scratch, optionally registered for asynchronous copies.

    Callers reserve the maximum size at construction. Never grow the list
    past that capacity or exchange its allocation while it is registered.
    """

    var data: List[Self.T]
    var _limit: Int
    var _pages: Optional[DeviceBuffer[DType.uint8]]
    var _ctx: DeviceContext[]

    def __init__(out self, ctx: DeviceContext[], n: Int) raises:
        if n < 0 or n > Int.max // max(1, size_of[Self.T]()):
            raise Error("Invalid staging capacity")
        self._ctx = ctx.copy()
        self._limit = n
        self.data = List[Self.T](capacity=n)
        self._pages = None
        var size = n * size_of[Self.T]()
        if size >= (1 << 20) and not ctx.device().is_host_unified():
            try:
                # SAFETY: this allocation outlives the registration, even
                # on errors. No device observes uninitialized elements.
                self._pages = ctx.wrap_host_memory[.uint8](
                    self.data.unsafe_ptr().unsafe_bitcast[UInt8](), size
                )
            except:
                pass

    def check_copy(self, ctx: DeviceContext[], count: Int) raises:
        # The allocator can supply more than the registered byte count.
        if not (0 <= count <= self._limit) or count > self.data.capacity():
            raise Error("Transfer exceeds staging capacity")
        if not (ctx == self._ctx):
            raise Error("Transfer uses a different staging stream")

    def __deinit__(deinit self):
        # MAX queues host unregistration on drop. Drain both that event
        # and any interrupted output copy before freeing the backing list.
        _ = self._pages^
        try:
            self._ctx.synchronize()
        except:
            pass
        _ = self.data^


trait Decoder(Deinitable, Movable):
    def run[
        inspect: Bool
    ](
        self,
        mut file: FileWindows,
        base: Int,
        frames: List[Frame],
        mut packets: List[Packet],
        workers: Int,
    ) raises:
        ...


struct CPU(Decoder):
    def __init__(out self):
        pass

    def run[
        inspect: Bool
    ](
        self,
        mut file: FileWindows,
        base: Int,
        frames: List[Frame],
        mut packets: List[Packet],
        workers: Int,
    ) raises:
        # Keep each work unit near 64 KiB on a 256-bit CPU. Give wider
        # vector machines more independent headers per scheduling decision.
        comptime tile = 128 * LANES
        var n = len(frames)
        var dst = packets.unsafe_ptr()
        var data = file.view(base).unsafe_ptr()

        def work(t: Int) {imm}:
            for i in range(t * tile, min((t + 1) * tile, n)):
                # SAFETY: disjoint tiles in a pre-sized batch.
                dst.unsafe_offset(i).unsafe_write(
                    decode[inspect](data, frames[i])
                )

        distribute(work, ceildiv(n, tile), min(workers, ceildiv(n, tile)))


def decode_kernel[
    inspect: Bool
](
    data: ImmPointer[UInt8, ImmUntrackedOrigin],
    index: ImmPointer[UInt8, ImmUntrackedOrigin],
    output: MutPointer[UInt8, MutUntrackedOrigin],
    n: UInt32,
):
    var i = global_idx.x
    if i < Int(n):
        # SAFETY: aligned device buffers contain n complete records.
        var f = index.unsafe_bitcast[Frame]().unsafe_offset(i)[]
        output.unsafe_bitcast[Packet]().unsafe_offset(i)[] = decode[inspect](
            data, f
        )


struct GPU(Decoder):
    var ctx: DeviceContext[]
    var partner: Optional[Partner]

    def __init__(out self, ctx: DeviceContext[]):
        """Use an existing stream without also opening another device."""
        self.ctx = ctx.copy()
        self.partner = None

    def __init__(out self, count: Int, method: String) raises:
        self.ctx = DeviceContext()
        self.partner = None
        if count == 2:
            self.partner = Partner(self.ctx, method)

    def run[
        inspect: Bool
    ](
        self,
        mut file: FileWindows,
        base: Int,
        frames: List[Frame],
        mut packets: List[Packet],
        workers: Int,
    ) raises:
        var dst = self.ctx.enqueue_create_buffer[DType.uint8](
            len(frames) * size_of[Packet]()
        )
        self.decode_into[inspect](file, base, frames, dst)
        self.ctx.enqueue_copy(packets.unsafe_ptr().unsafe_bitcast[UInt8](), dst)
        file.synchronize()

    def decode_into[
        inspect: Bool
    ](
        self,
        mut file: FileWindows,
        base: Int,
        frames: List[Frame],
        dst: DeviceBuffer[DType.uint8],
    ) raises:
        comptime assert size_of[Packet]() == 64 and size_of[Frame]() == 16
        comptime threads = WARP_SIZE * 4
        var n = len(frames)
        var last = frames[n - 1]
        var raw = file.enqueue(base, Int(last.offset) + Int(last.captured()))
        var index = self.ctx.enqueue_create_buffer[DType.uint8](
            n * size_of[Frame]()
        )
        # SAFETY: sizes above match the initialized frame prefix and the
        # reserved packet array. Both remain borrowed through synchronize.
        self.ctx.enqueue_copy(
            index, frames.unsafe_ptr().unsafe_bitcast[UInt8]()
        )
        self.ctx.enqueue_function[decode_kernel[inspect]](
            raw,
            index,
            dst,
            UInt32(n),
            grid_dim=ceildiv(n, threads),
            block_dim=threads,
        )

    def stage(
        self,
        mut file: FileWindows,
        base: Int,
        frames: List[Frame],
        dst: DeviceBuffer[DType.uint8],
        mut staging: List[Packet],
        workers: Int,
        policy: DecodePolicy,
    ) raises -> Int:
        var n = len(frames)
        var last = frames[n - 1]
        var raw_size = Int(last.offset) + Int(last.captured())
        # When payload bytes dominate, have host workers gather just the
        # 64-byte metadata. Keep raw decode on device for short frames.
        if policy.host or (
            not policy.device
            and raw_size > 5 * n * size_of[Packet]()
            and workers > 1
            and file.transfer_kind() != "shared"
        ):
            # SAFETY: CPU.run initializes the whole prefix in disjoint tiles
            # and Packet has no owning fields. Keep it alive through sync.
            staging.resize(unsafe_uninit_length=n)
            CPU().run[False](file, base, frames, staging, workers)
            self.ctx.enqueue_copy(
                dst, staging.unsafe_ptr().unsafe_bitcast[UInt8]()
            )
            self.ctx.synchronize()
            return n
        self.decode_into[False](file, base, frames, dst)
        file.synchronize()
        return 0
