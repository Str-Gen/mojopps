"""Bounded host handoff. Compare every selected position and key tag."""

from std.testing import assert_equal, assert_true
from schedule import try_pair
from long_runs import _select_tags, _group_by_tag
from group import LONG_TAG, MAX_LONG


def check(mask: ImmSpan[UInt8, _], keys: Int, width: Int) raises:
    var positions = List[UInt32](capacity=width)
    var tags = List[UInt8](length=width + 1 if keys > 1 else 1, fill=254)
    var starts = List[Int](length=keys + 1, fill=0)
    var order = List[UInt16](length=width, fill=0)
    var pos = 0
    var checks = 0
    while pos < len(mask):
        var first = pos
        pos = _select_tags(
            mask, keys, pos, width, positions, Span(tags)[: len(tags) - 1]
        )
        assert_true(first < pos <= len(mask))
        var seen = 0
        for i in range(first, pos):
            if mask[i] >= LONG_TAG:
                assert_equal(positions[seen], UInt32(i))
                if keys > 1:
                    assert_equal(tags[seen], mask[i] - LONG_TAG)
                seen += 1
        assert_equal(len(positions), seen)
        assert_equal(tags[len(tags) - 1], UInt8(254))
        if pos < len(mask):
            assert_equal(seen, width)
        if keys > 1:
            _group_by_tag(Span(tags)[:seen], Span(starts), Span(order))
            assert_equal(starts[0], 0)
            assert_equal(starts[keys], seen)
            for k in range(keys):
                var previous = -1
                for j in range(starts[k], starts[k + 1]):
                    var index = Int(order[j])
                    assert_true(previous < index < seen)
                    assert_equal(tags[index], UInt8(k))
                    previous = index
        checks += seen
    var expected = 0
    for tag in mask:
        expected += Int(tag >= LONG_TAG)
    assert_equal(checks, expected)


def check_join() raises:
    for reject in [-1, 0, 1]:
        for fail in [-1, 0, 1, 2]:
            var visits = Array[Int, 2](fill=0)
            var seen = visits.unsafe_ptr()

            def run(i: Int) raises {imm} -> Bool:
                # SAFETY: each worker has a unique array element.
                seen.unsafe_offset(i)[] += 1
                if i == fail or fail == 2:
                    raise Error("left" if i == 0 else "right")
                return i != reject

            var error = False
            var accepted = False
            try:
                accepted = try_pair(run)
            except err:
                error = True
                assert_equal(String(err), "right" if fail == 1 else "left")
            assert_equal(error, fail >= 0)
            assert_equal(accepted, fail < 0 and reject < 0)
            assert_equal(visits[0], 1)
            assert_equal(visits[1], 1)


def main() raises:
    check_join()
    for count in [1, 2, 17, MAX_LONG]:
        var mask = List[UInt8]()
        for i in range(527):
            var tag = UInt8(LONG_TAG + i % count)
            if i % 7 == 0:
                tag = 0
            elif i % 3 == 0:
                tag = 2
            mask.append(tag)
        for width in [1, 7, 8, 15, 16, 31, 32, 63, 64, 65, 257, 526, 527, 528]:
            check(Span(mask), count, width)
        if count == 1:
            var single = List[UInt8](length=262145, fill=UInt8(LONG_TAG))
            for n in [65535, 65536, 65537, 262143, 262144]:
                check(Span(single), count, n)
            single[262143] = UInt8(LONG_TAG + 1)
            var one = List[UInt32](capacity=262144)
            var unused = List[UInt8]()
            assert_equal(
                _select_tags(Span(single), count, 0, 262144, one, Span(unused)),
                -1,
            )
        if count == MAX_LONG:
            var many = List[UInt8](length=65537, fill=255)
            check(Span(many), count, 65536)
    var tags = List[UInt8](length=257, fill=0)
    var selected = List[UInt32](capacity=257)
    var mask = List[UInt8](length=257, fill=3)
    for i in range(len(mask)):
        for invalid in [1, 12, 255]:
            mask[i] = UInt8(invalid)
            assert_equal(
                _select_tags(Span(mask), 9, 0, 257, selected, Span(tags)), -1
            )
        mask[i] = 3
    print("Host handoff positions, stable tag groups and malformed tags passed")
