"""A single device can test the two-owner probe's corruption detector."""
from std.testing import assert_equal, assert_raises
from max.gpu.host import DeviceContext
from packet import Packet
from routing import BATCH, STRIDE, check_range, fetch


def main() raises:
    var ctx = DeviceContext()
    var other = DeviceContext(Int(ctx.device().id), api=ctx.api())
    var storage = ctx.enqueue_create_buffer[.uint8](3 * STRIDE)
    var input = [Packet(9), Packet(4), Packet(12)]
    var expected: List[Packet] = [input[1], input[2]]
    var dst = List[Packet]()
    ctx.enqueue_copy(storage, input.unsafe_ptr().unsafe_bitcast[UInt8]())
    ctx.synchronize()
    check_range(ctx, storage, 1, expected, dst)
    assert_equal(len(dst), 2)
    for i in range(2 * STRIDE):
        # SAFETY: expected owns two complete trivial packets. Toggle
        # one byte then restore it before trying the next offset.
        var byte = (
            expected.unsafe_ptr().unsafe_bitcast[UInt8]().unsafe_offset(i)
        )
        byte[] ^= 1
        with assert_raises():
            check_range(ctx, storage, 1, expected, dst)
        byte[] ^= 1
    check_range(ctx, storage, 1, expected, dst)
    with assert_raises():
        check_range(ctx, storage, 0, expected, dst)
    with assert_raises():
        check_range(other, storage, 1, expected, dst)
    for start in [-1, 2, Int.max]:
        with assert_raises():
            check_range(ctx, storage, start, expected, dst)
    for length in [-1, BATCH + 1, Int.max]:
        with assert_raises():
            fetch(ctx, storage, 0, length, dst)
    fetch(ctx, storage, 3, 0, dst)
    assert_equal(len(dst), 0)
    print("Every byte, shifted owner, bounds and stream checks passed")
