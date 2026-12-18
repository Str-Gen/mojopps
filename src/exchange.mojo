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
                    first.enable_peer_access(self.ctx)
                    self.ctx.enable_peer_access(first)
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
            # Bound host staging independently of the size of the capture.
            # Waiting for the consumer before refill also covers the tail.
            var width = min(len(src), 32 << 20)
            var stage = first.enqueue_create_host_buffer[.uint8](width)
            for offset in range(0, len(src), width):
                var n = min(len(src) - offset, width)
                var window = stage.create_sub_buffer[.uint8](0, n)
                first.enqueue_copy(
                    window, src.create_sub_buffer[.uint8](offset, n)
                )
                first.synchronize()
                self.ctx.enqueue_copy(
                    dst.create_sub_buffer[.uint8](offset, n), window
                )
                self.ctx.synchronize()
