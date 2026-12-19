"""Compare first touch and warm construction in one process."""

from max.gpu.host import DeviceContext
from std.sys import argv
from std.time import perf_counter
from schedule import try_pair
from flywheel import DeviceLink, HostWindow


def probe(concurrent: Bool) raises:
    var start = perf_counter()
    var contexts: Array[Optional[DeviceContext[]], 2] = [None, None]
    var slots = contexts.unsafe_ptr()
    var elapsed = Array[Float64, 2](fill=0)
    var times = elapsed.unsafe_ptr()

    def create(i: Int) raises {imm} -> Bool:
        var begin = perf_counter()
        # SAFETY: two disjoint slots, joined before the caller reads them.
        var ctx = DeviceContext(i)
        ctx.synchronize()
        times.unsafe_offset(i)[] = perf_counter() - begin
        slots.unsafe_offset(i)[] = ctx^
        return True

    if concurrent:
        _ = try_pair(create)
    else:
        _ = create(0)
        _ = create(1)
    var built = perf_counter()
    var a = contexts[0].take()
    var b = contexts[1].take()
    var link = DeviceLink[DType.uint8](a, b, method="peer")
    var ready = perf_counter()
    var x = a.enqueue_create_buffer[.uint8](4097)
    var y = b.enqueue_create_buffer[.uint8](4097)
    var h = HostWindow[DType.uint8](a, 4097)
    var k = HostWindow[DType.uint8](b, 4097)
    var rx = a.enqueue_create_buffer[.uint8](4097)
    var ry = b.enqueue_create_buffer[.uint8](4097)
    a.synchronize()
    b.synchronize()
    var allocated = perf_counter()
    for i in range(4097):
        h.span()[i] = UInt8(i)
        k.span()[i] = UInt8(i + 1)
    try:
        # Keep both windows and all four buffers alive through the drains.
        a.enqueue_copy(x, h.span().unsafe_ptr())
        b.enqueue_copy(y, k.span().unsafe_ptr())
        link.exchange(x, y, rx, ry)
        a.enqueue_copy(h.span().unsafe_ptr(), rx)
        b.enqueue_copy(k.span().unsafe_ptr(), ry)
        a.synchronize()
        b.synchronize()
    except err:
        try:
            a.synchronize()
        except:
            pass
        try:
            b.synchronize()
        except:
            pass
        raise err^
    var done = perf_counter()
    for i in range(4097):
        if h.span()[i] != UInt8(i + 1) or k.span()[i] != UInt8(i):
            raise Error("Peer exchange mismatch")
    print(
        "contexts",
        built - start,
        "first",
        elapsed[0],
        "second",
        elapsed[1],
        "link",
        ready - built,
        "buffer",
        allocated - ready,
        "exchange",
        done - allocated,
    )


def main() raises:
    var args = argv()
    if len(args) != 2 or (args[1] != "serial" and args[1] != "parallel"):
        raise Error("Choose serial or parallel")
    var concurrent = args[1] == "parallel"
    for _ in range(3):
        probe(concurrent)
