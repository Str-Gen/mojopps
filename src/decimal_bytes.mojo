"""Write pairs of ASCII digits into little-endian CSV buffers.

The only private stdlib dependency is Mojo 1.3's Dragonbox conversion
below. Keep the standard formatter as the test oracle on compiler upgrades.
Scientific notation and special values go directly to that formatter.
"""

from std.builtin._format_float import _to_decimal
from std.utils.numerics import FPUtils
from std.bit import count_leading_zeros
from std.builtin.globals import global_constant


@inline(.always)
def pair(value: UInt8) -> UInt16:
    """Pack two decimal digits for a value in 0..99."""
    return UInt16(value // 10 + 48) | (UInt16(value % 10 + 48) << 8)


def _thresholds() -> Array[UInt64, 20]:
    var powers = Array[UInt64, 20](fill=1)
    comptime for i in range(1, 20):
        powers[i] = powers[i - 1] * 10
    return powers^


comptime THRESHOLDS = _thresholds()


@inline(.always)
def _digits(x: UInt64) -> Int:
    # floor(log10(2) * k) is (1233 * k) >> 12 for k = 0..63.
    var lo = ((63 - Int(count_leading_zeros(x | 1))) * 1233) >> 12
    return lo + 1 + Int(x >= global_constant[THRESHOLDS]()[lo + 1])


@inline(.always)
def _write(
    mut data: List[UInt8], var x: UInt64, var end: Int, n: Int
) -> UInt64:
    """Write n low digits backwards into [end-n,end) and return the rest."""
    # SAFETY: callers reserve the destination range before passing its end.
    # Each pair consumes two bytes. An odd tail consumes exactly one more.
    var outp = data.unsafe_ptr()
    for _ in range(n >> 1):
        end -= 2
        outp.unsafe_offset(end).unsafe_bitcast[UInt16]().unsafe_store[
            alignment=1
        ](pair(UInt8(x % 100)))
        x //= 100
    if n & 1:
        outp.unsafe_offset(end - 1)[] = UInt8(x % 10) + 48
        x //= 10
    return x


def large_integer(mut data: List[UInt8], value: UInt64):
    var n = _digits(value)
    var end = len(data) + n
    data.resize(unsafe_uninit_length=end)
    _ = _write(data, value, end, n)


def fraction(mut data: List[UInt8], x: Float64) -> Bool:
    """Return False without changing data when standard formatting is needed."""
    # Preserve the library's exact conversion and rounding decisions. Only
    # format notation with digits on both sides of the decimal point.
    if abs(x) < 0.0001 or not (abs(x) < 9007199254740992.0):
        return False
    var sig = FPUtils.get_mantissa_uint(x)
    var exp = FPUtils.get_exponent_biased(x)
    _to_decimal[DType.float64](sig, exp)
    if exp >= 0 or exp < -20:
        return False
    var whole = max(1, _digits(UInt64(sig)) + exp)
    if x < 0:
        data.append(45)
    var point = len(data) + whole
    var end = point + 1 - exp
    data.resize(unsafe_uninit_length=end)
    var integer = _write(data, UInt64(sig), end, -exp)
    data[point] = 46
    _ = _write(data, integer, point, whole)
    return True
