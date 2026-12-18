"""Check index limits without allocating GiB of packet storage."""

from std.testing import assert_equal, assert_true
from device import _slots, MAX_OWNER, MAX_TABLE_KEYS, workspace
from features import Detailed


def main() raises:
    comptime m = MAX_TABLE_KEYS
    assert_equal(_slots(m, 1), 1 << 31)
    assert_equal(_slots(m + 1, 1), 0)
    assert_equal(_slots(m + 1, 2), 1 << 31)
    assert_equal(_slots(2 * MAX_OWNER, 2), 0)
    assert_equal(_slots(2 * MAX_OWNER, 4), 1 << 31)
    # Large artificial budget isolates integer-width limits.
    comptime huge = 1 << 42
    for devices in [1, 2]:
        for n in [m - 1, m, m + 1, MAX_OWNER, MAX_OWNER + 1]:
            var (parts, _) = workspace[Detailed](
                n, n * devices, 3, devices, huge, huge, False
            )
            if n > MAX_OWNER:
                assert_equal(parts, 0)
            else:
                assert_equal(parts, devices * (1 if n <= m else 2))
                assert_true(_slots(n * devices, parts) <= 1 << 31)
        var (scans, _) = workspace[Detailed](
            1, 1, 1 << 32, devices, huge, huge, False
        )
        assert_equal(scans, 0)
        var (tight, _) = workspace[Detailed](
            m + 1, 1, 0, devices, 1 << 30, huge, True
        )
        assert_equal(tight, 0)
