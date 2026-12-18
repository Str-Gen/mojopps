"""Adapt Flywheel's typed, completed transfers to byte ranges in packet stores."""

from max.gpu.host import DeviceContext, DeviceBuffer
from flywheel import DeviceLink

comptime Buffer = DeviceBuffer[DType.uint8]
comptime Link = DeviceLink[DType.uint8]


struct Partner(Movable):
    """Keep the other context and the selected transport across input files."""

    var ctx: DeviceContext[]
    var peer: Bool
    var _link: Link

    def __init__(out self, first: DeviceContext[], method: String) raises:
        var other = DeviceContext(1)
        if first.device().id == other.device().id:
            raise Error("Two distinct GPU devices are required")
        self._link = Link(first, other, method=method)
        self.peer = self._link.uses_peer()
        self.ctx = other^

    def channel(self) -> Link:
        """One private staging pool per sequential routing operation."""
        return Link(self._link)


def exchange(
    mut link: Link,
    out0: Buffer,
    out1: Buffer,
    tmp0: Buffer,
    tmp1: Buffer,
    offset0: Int,
    n0: Int,
    offset1: Int,
    n1: Int,
) raises:
    """Send each temporary prefix into the opposite ordered packet store."""
    link.exchange(
        tmp0.create_sub_buffer[.uint8](0, n1),
        tmp1.create_sub_buffer[.uint8](0, n0),
        out0.create_sub_buffer[.uint8](offset0, n0),
        out1.create_sub_buffer[.uint8](offset1, n1),
    )
