"""CSV bytes must agree with the standard formatter and integral projection."""

from std.testing import assert_equal
from std.memory import bitcast
from parquet import RowBuffer
from decimal_bytes import large_integer


def verify[T: Writable, //](mut row: RowBuffer, value: T) raises:
    row.clear()
    row.data.append(44)
    row.csv(value)
    var expected = String()
    comptime if T == Float64:
        var x = rebind[Float64](value)
        if abs(x) < 9007199254740992.0 and Float64(Int64(x)) == x:
            expected.write(Int64(x))
        else:
            expected.write(x)
    else:
        expected.write(value)
    assert_equal(row.data[0], UInt8(44))
    assert_equal(len(row.data), 1 + expected.byte_length())
    for i in range(len(row.data) - 1):
        assert_equal(row.data[i + 1], expected.as_bytes()[i])


def main() raises:
    var row = RowBuffer()
    verify(row, Int64.min)
    verify(row, Int64.max)
    for i in range(-1024, 1024):
        verify(row, Int64(i))
        verify(row, Float64(i) / 1000)
    var n: Int64 = 1
    for k in range(19):
        for j in range(-2, 3):
            verify(row, n + Int64(j))
            verify(row, Float64(n + Int64(j)) / 123)
        if k < 18:
            n *= 10
    for bit in range(64):
        for delta in [-1, 0, 1]:
            var unsigned = (UInt64(1) << UInt64(bit)) + UInt64(delta)
            row.clear()
            large_integer(row.data, unsigned)
            var string = String(unsigned)
            assert_equal(len(row.data), string.byte_length())
            for i in range(len(row.data)):
                assert_equal(row.data[i], string.as_bytes()[i])
    for x in [
        Float64(0.0),
        -0.0,
        0.0001,
        -0.0001,
        0.00001,
        1.0e15,
        1.0e16,
        1.0e-300,
        9007199254740992.0,
    ]:
        var bits = bitcast[DType.uint64](x)
        for i in range(-64, 65):
            verify(row, bitcast[DType.float64](bits + UInt64(i)))
    # Include subnormal, non-finite, negative and long decimal significands.
    var mix: UInt64 = 42
    for _ in range(100000):
        mix = mix * 6364136223846793005 + 1442695040888963407
        verify(row, bitcast[DType.float64](mix))
        verify(
            row,
            bitcast[DType.float64](
                (mix & ((1 << 52) - 1)) | ((1010 + (mix % 65)) << 52)
            ),
        )
        verify(row, Int64(mix))
