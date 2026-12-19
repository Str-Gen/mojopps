"""Clean projections can lack a stable identifier for otherwise similar rows."""

from itertools import permutations
import math
import random
import unittest

from compare import compare, compare_rows


class Matching(unittest.TestCase):
    def test_float_before_different_flags(self):
        compare("mean,SYN\n1.0,1\n1.0000000000001,0\n",
                "mean,SYN\n1.0,0\n1.0000000000001,1\n", "clean")
        compare_rows(["mean", "SYN"], [(1., 1), (1. + 1e-14, 0)],
                     [(1., 0), (1. + 1e-14, 1)], "typed")

    def test_reassign_earlier_match(self):
        # Both left rows match the first right row. Only the first
        # left row matches the second right row.
        compare_rows(["x", "y"], [(0., 0.), (1e-10, 1.3e-9)],
                     [(0., 5e-10), (2e-10, -6e-10)], "ambiguous")

    def test_multiplicity_and_exact_values(self):
        for names, left, right in [
            (["x"], [(1.,), (1.,), (2.,)], [(1.,), (2.,), (2.,)]),
            (["x"], [(1.,)], [(1.,), (1.,)]),
            (["x"], [(2**55,)], [(2**55 + 1,)]),
            (["timestamp"], [(1.7e9,)], [(1.7e9 + .001,)]),
            (["ct_srv_src"], [(1,), (2,)], [(2,), (1,)]),
            (["x", "flag"], [(1., 1), (1., 0)], [(1., 1), (1., 1)]),
        ]:
            with self.assertRaises(AssertionError):
                compare_rows(names, left, right, "changed")
        with self.assertRaises(AssertionError):
            compare("count\n9007199254740992\n", "count\n9007199254740993\n", "int")

    def test_against_all_permutations(self):
        rng = random.Random(474)
        for n in range(1, 6):
            def rows():
                return [(rng.randrange(4) * 7e-10, rng.randrange(3) * 7e-10)
                        for _ in range(n)]

            a = rows()
            for _ in range(30):
                b = rows()
                expected = any(all(math.isclose(x, y, abs_tol=1e-9, rel_tol=1e-12)
                                   for u, v in zip(a, order) for x, y in zip(u, v))
                               for order in permutations(b))
                try:
                    compare_rows(["x", "y"], a, b, "property")
                    actual = True
                except AssertionError:
                    actual = False
                self.assertEqual(expected, actual, (a, b))


if __name__ == "__main__":
    unittest.main()
