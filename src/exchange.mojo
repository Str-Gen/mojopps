"""A second device and an explicit, synchronous transport for ready bytes."""

from max.gpu.host import DeviceContext, DeviceBuffer

comptime Buffer = DeviceBuffer[DType.uint8]


struct Partner(Movable):
    """Keep the second context alive across input files.

    Both sources and destinations must outlive the transfer. Each call
    returns with the destination ready for kernels on its owning stream.
    """

    var ctx: DeviceContext[]
    var peer: Bool

    def __init__(out self, first: DeviceContext[], method: String) raises:
        var other = DeviceContext(1)
        if first.device().id == other.device().id:
            raise Error("Two distinct GPU devices are required")
        self.ctx = other^
        self.peer = False
        if method != "staged":
            try:
                if first.device().can_access_peer(
                    self.ctx.device()
                ) and self.ctx.device().can_access_peer(first.device()):
                    # DMA between DeviceBuffers uses the driver's copy API.
                    # No kernel dereferences remote storage. Mapping peer pools
                    # here also asks some runtimes to remap host memory.
                    self.peer = True
            except e:
                if method == "peer":
                    raise e^
            if not self.peer and method == "peer":
                raise Error("Bidirectional peer access unavailable")

    def send(
        self,
        first: DeviceContext[],
        src: Buffer,
        dst: Buffer,
    ) raises:
        if len(src) != len(dst):
            raise Error("Exchange buffers must have identical lengths")
        if not len(src):
            return
        first.synchronize()
        if self.peer:
            # The source stream is drained and the source is immutable
            # through the destination fence. No implicit stream joins.
            self.ctx.enqueue_copy_no_cross_stream_sync(dst, src)
            self.ctx.synchronize()
        else:
            stage_copy(first, self.ctx, src, dst)


def stage_copy(
    sender: DeviceContext[], receiver: DeviceContext[], src: Buffer, dst: Buffer
) raises:
    if len(src) != len(dst):
        raise Error("Staging buffers must have identical lengths")
    if not len(src):
        return
    # Bound host staging independently of the size of the capture.
    # Waiting for the consumer before refill also covers the tail.
    var width = min(len(src), 32 << 20)
    var stage = sender.enqueue_create_host_buffer[.uint8](width)
    for offset in range(0, len(src), width):
        var n = min(len(src) - offset, width)
        var window = stage.create_sub_buffer[.uint8](0, n)
        sender.enqueue_copy(window, src.create_sub_buffer[.uint8](offset, n))
        sender.synchronize()
        receiver.enqueue_copy(dst.create_sub_buffer[.uint8](offset, n), window)
        receiver.synchronize()


def exchange(
    first: DeviceContext[],
    partner: Partner,
    out0: Buffer,
    out1: Buffer,
    tmp0: Buffer,
    tmp1: Buffer,
    offset0: Int,
    n0: Int,
    offset1: Int,
    n1: Int,
) raises:
    """Exchange ready prefixes and fence both consumers before scratch reuse.

    The first stream produces tmp0 for out1. Its peer produces tmp1 for
    out0. Offsets and lengths are expressed in destination bytes.
    """
    first.synchronize()
    partner.ctx.synchronize()
    try:
        if n1:
            var dst = out1.create_sub_buffer[.uint8](offset1, n1)
            var src = tmp0.create_sub_buffer[.uint8](0, n1)
            if partner.peer:
                partner.ctx.enqueue_copy_no_cross_stream_sync(dst, src)
            else:
                stage_copy(first, partner.ctx, src, dst)
        if n0:
            var dst = out0.create_sub_buffer[.uint8](offset0, n0)
            var src = tmp1.create_sub_buffer[.uint8](0, n0)
            if partner.peer:
                first.enqueue_copy_no_cross_stream_sync(dst, src)
            else:
                stage_copy(partner.ctx, first, src, dst)
    finally:
        try:
            first.synchronize()
        finally:
            partner.ctx.synchronize()
