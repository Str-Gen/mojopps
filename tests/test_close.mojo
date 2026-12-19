"""Exercise the final flow copy, including rejected and incomplete blocks."""

from std.math import ceildiv
from std.memory import alloc, Layout, unsafe_memset
from std.sys import size_of
from std.testing import assert_equal, assert_true, assert_false
from max.gpu.host import DeviceContext
from capture import Tick
from continuation import Saved, close_tile, CLOSE_LANES, WORDS, KEYS, ERROR
from device import BLOCK
from features import Detailed
from packet import Packet
from reduce import Result, Cursor
from session import Policy, Flow, ACTIVE, IDLE, SHUTDOWN, OPEN


def check[
    lanes: Int
](
    ctx: DeviceContext[],
    n: Int,
    room: Int,
    final: Bool,
    *,
    reject: Bool = False,
    offset: Int = 0,
) raises:
    comptime stride = size_of[Saved[Detailed]]()
    comptime result = size_of[Result[Detailed]]()
    comptime group = BLOCK // lanes
    var policy = Policy(30, 10, 0)
    # Byte buffers are later read through typed pointers. Give those
    # pointers the same alignment as the live device records.
    comptime StateBytes = Layout[UInt8, alignment=.of[Saved[Detailed]]()]
    comptime RowBytes = Layout[UInt8, alignment=.of[Result[Detailed]]()]
    var input = alloc(StateBytes(length=n * stride)).into_managed()
    unsafe_memset(input.unsafe_ptr(), 0, len(input))
    var table = input.unsafe_span()
    var before = table.unsafe_ptr().unsafe_bitcast[Saved[Detailed]]()
    var expected = List[Int](length=n, fill=OPEN)
    var total = 0
    for i in range(n):
        var p = Packet(Int64((i % 4) * 20))
        p.kind = 6
        p.src[0] = UInt32(i + 1)
        var cursor = Cursor[Detailed](p, policy)
        cursor.opened = i % 7 != 0
        cursor.previous = 3 if i % 5 == 0 else 1
        # The scan at index three cannot expire a key that consumed
        # that packet already. A final clock at 55 still can.
        if cursor.opened and not reject:
            if cursor.previous < 3 and i % 4 < 2:
                expected[i] = ACTIVE if i % 4 == 0 else IDLE
            elif final:
                if i % 4 < 2:
                    expected[i] = ACTIVE
                else:
                    expected[i] = IDLE if i % 4 == 2 else SHUTDOWN
        total += Int(expected[i] != OPEN)
        before.unsafe_offset(i).unsafe_write(Saved[Detailed](cursor^, -1))
        # Fill even the padding of the numeric metrics with a different
        # pattern per key. The close kernel never evaluates these fields.
        var raw = Pointer(
            to=before.unsafe_offset(i)[].cursor.flow.metrics
        ).unsafe_bitcast[UInt8]()
        for j in range(size_of[Detailed]()):
            raw.unsafe_offset(j)[] = UInt8((i * 71 + j * 53) & 255)

    var states = ctx.enqueue_create_buffer[.uint8](len(table))
    var control = ctx.enqueue_create_buffer[.uint32](WORDS)
    var info = Array[UInt32, WORDS](fill=0)
    info[KEYS] = UInt32(n if not reject else n + 1)
    info[ERROR] = UInt32(reject)
    var tick = Tick(3, 30)
    var scans = ctx.enqueue_create_buffer[.uint8](size_of[Tick]())
    var results = ctx.enqueue_create_buffer[.uint8](
        (offset + room + 1) * result
    )
    var rows = ctx.enqueue_create_buffer[.uint32](1)
    var output = alloc(RowBytes(length=len(results))).into_managed()
    var updated = alloc(StateBytes(length=len(table))).into_managed()
    # Both copies cover the complete allocation before inspection.
    var copied = output.unsafe_span()
    var after = updated.unsafe_span()
    var count: UInt32 = 0
    try:
        ctx.enqueue_copy(states, table.unsafe_ptr())
        ctx.enqueue_copy(control, info.unsafe_ptr())
        ctx.enqueue_copy(scans, Pointer(to=tick).unsafe_bitcast[UInt8]())
        results.enqueue_fill(0xBC)
        rows.enqueue_fill(UInt32(offset))
        ctx.enqueue_function[close_tile[Detailed, stride, lanes]](
            states,
            control,
            scans,
            results,
            rows,
            UInt32(offset + room),
            UInt32(1),
            Int64(55),
            UInt32(final),
            policy.active,
            policy.idle,
            policy.early,
            grid_dim=ceildiv(n + 1, group),
            block_dim=BLOCK,
        )
        ctx.enqueue_copy(Pointer(to=count), rows)
        ctx.enqueue_copy(copied.unsafe_ptr(), results)
        ctx.enqueue_copy(after.unsafe_ptr(), states)
    finally:
        ctx.synchronize()
    assert_equal(Int(count), offset + total)
    for j in range(offset * result):
        assert_equal(copied[j], UInt8(0xBC))
    var seen = List[Bool](length=n, fill=False)
    var end = offset + min(total, room)
    for r in range(offset, end):
        ref row = (
            copied.unsafe_ptr()
            .unsafe_bitcast[Result[Detailed]]()
            .unsafe_offset(r)[]
        )
        var key = Int(row.flow.session.key.src[0]) - 1
        assert_true(0 <= key < n)
        assert_false(seen[key])
        seen[key] = True
        assert_true(expected[key] != OPEN)
        assert_equal(row.cause, Int64(expected[key]))
        comptime if lanes > 1:
            var dst = Pointer(to=row.flow).unsafe_bitcast[UInt8]()
            var src = Pointer(
                to=before.unsafe_offset(key)[].cursor.flow
            ).unsafe_bitcast[UInt8]()
            for j in range(size_of[Flow[Detailed]]()):
                assert_equal(dst.unsafe_offset(j)[], src.unsafe_offset(j)[])
    for j in range(end * result, len(copied)):
        assert_equal(copied[j], UInt8(0xBC))
    if reject:
        assert_true(after == table)
    else:
        for i in range(n):
            ref c = (
                after.unsafe_ptr()
                .unsafe_bitcast[Saved[Detailed]]()
                .unsafe_offset(i)[]
                .cursor
            )
            assert_equal(c.previous, -1)
            assert_equal(c.opened, i % 7 != 0 and expected[i] == OPEN)


def main() raises:
    var ctx = DeviceContext(0)
    comptime for turn in range(2):
        comptime lanes = CLOSE_LANES if turn else 1
        comptime group = BLOCK // lanes
        for n in [1, group - 1, group, group + 1, 2 * group + 7]:
            check[lanes](ctx, n, n, True)
            check[lanes](ctx, n, n, False)
            check[lanes](ctx, n, n // 3, True)
            check[lanes](ctx, n, 0, True)
            check[lanes](ctx, n, n, True, reject=True)
            check[lanes](ctx, n, n, True, offset=3)
            check[lanes](ctx, n, n // 3, True, offset=5)
    print("70 scalar and cooperative sweep cases passed")
