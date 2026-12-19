"""Mixed batches and small chunks share one ordered Parquet file."""

from std.memory import bitcast
from std.sys import argv
from std.testing import assert_equal, assert_raises
from parquet import (
    RowBuffer,
    Output,
    INTEGER,
    MICROS,
    UTF8,
    DOUBLE,
    GROUP_ROWS,
)


def fill(mut buf: RowBuffer, first: Int, stop: Int, strings: Bool):
    for i in range(first, stop):
        buf.value(Int64(i))
        if strings:
            if i % 2:
                buf.value("λ")
            else:
                buf.value("")
        var bits = UInt64(0x7FF8_0000_0000_0000) + UInt64(i)
        if i % 2:
            bits = UInt64(0x8000_0000_0000_0000)
        buf.value(bitcast[.float64](bits))
        buf.fixed(MICROS, Int64(i - 1024))
        if strings:
            buf.value(String("item", i))
            buf.value(Int64(i) * 991)
        buf.value(Int64(-i))


def check(path: String, strings: Bool, workers: Int, batch: Bool) raises:
    var layout: List[UInt8] = [INTEGER, DOUBLE, MICROS, INTEGER]
    var names = String("id,measure,time,delta")
    if strings:
        layout = [INTEGER, UTF8, DOUBLE, MICROS, UTF8, INTEGER, INTEGER]
        names = "id,short,measure,time,name,code,delta"
    var outp = Output(path, names, layout, False, workers)
    var first = 0
    var use_batch = False
    for count in [
        11,
        0,
        3,
        5,
        6,
        2 * GROUP_ROWS + 21,
        17,
        1,
        GROUP_ROWS + 17,
        8,
        24,
    ]:
        if batch and use_batch:
            var parts = List[RowBuffer](capacity=workers)
            for w in range(workers):
                var part = RowBuffer()
                var lo = first + w * count // workers
                var hi = first + (w + 1) * count // workers
                fill(part, lo, hi, strings)
                parts.append(part^)
            outp.write_batch(Span(parts), count)
        else:
            var buf = RowBuffer()
            fill(buf, first, first + count, strings)
            outp.write(buf)
        first += count
        use_batch = not use_batch
        assert_equal(outp.count, first % GROUP_ROWS)
        assert_equal(outp.total, first - outp.count)
    outp^.close()


def invalid() raises:
    for trial in range(8):
        var parts = List[RowBuffer]()
        for w in range(2):
            var part = RowBuffer()
            fill(part, w, w + 1, True)
            if w:
                if trial == 0:
                    part.data.clear()
                elif trial == 1:
                    part.data[3] = 255
                elif trial == 2:
                    part.data.append(0)
                elif trial == 3:
                    _ = part.numbers.pop()
                elif trial == 4:
                    part.numbers.clear()
                elif trial == 5:
                    _ = part.data.pop()
            parts.append(part^)
        var sink = Output(
            "/dev/null",
            "id,short,measure,time,name,code,delta",
            [INTEGER, UTF8, DOUBLE, MICROS, UTF8, INTEGER, INTEGER],
            False,
            2,
        )
        with assert_raises():
            sink.write_batch(
                Span(parts), 3 if trial == 6 else 1 if trial == 7 else 2
            )
        with assert_raises(contains="already failed"):
            sink.write(RowBuffer())
        assert_equal(sink.count, 0)
        assert_equal(sink.total, 0)
        sink^.close()


def reject_late(path: String) raises:
    # Validate both the current and later groups before sending a page.
    # A previous partial group shares the same output handle.
    var sink = Output(
        path,
        "id,short,measure,time,name,code,delta",
        [INTEGER, UTF8, DOUBLE, MICROS, UTF8, INTEGER, INTEGER],
        False,
        4,
    )
    var head = RowBuffer()
    fill(head, 0, 7, True)
    sink.write(head)
    var rows = List[RowBuffer](length=3, fill_with=lambda i: RowBuffer())
    fill(rows[0], 7, GROUP_ROWS + 10, True)
    fill(rows[2], GROUP_ROWS + 10, GROUP_ROWS + 11, True)
    _ = rows[2].data.pop()
    with assert_raises(contains="string"):
        sink.write_batch(Span(rows))
    assert_equal(sink.count, 7)
    assert_equal(sink.total, 0)
    sink^.close()
    with open(path, "r") as f:
        assert_equal(f.read(), "PAR1")


def main() raises:
    var args = argv()
    if len(args) != 2:
        raise Error("Expected an output prefix")
    invalid()
    reject_late(String(args[1], "-invalid"))
    with assert_raises(contains="worker"):
        _ = Output("/dev/null", "n", [INTEGER], True, 0)
    for strings in [False, True]:
        var stem = String(args[1], Int(strings))
        check(stem + "-serial", strings, 1, False)
        for w in [1, 2, 7, 32]:
            check(String(stem, "-", w), strings, w, True)
    print("Rejected 10 invalid writes or settings")
