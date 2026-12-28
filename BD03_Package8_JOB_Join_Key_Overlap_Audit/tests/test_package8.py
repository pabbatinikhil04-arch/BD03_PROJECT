import math
import unittest


def is_heavy(freq, cutoff):
    return int(freq) >= int(cutoff)


def pair_join_rows(left_freq, right_freq):
    if left_freq < 0 or right_freq < 0:
        raise ValueError("frequencies must be non-negative")
    return int(left_freq) * int(right_freq)


def capped_candidate(left_freq, right_freq, row_cap):
    if row_cap <= 0:
        raise ValueError("row_cap must be positive")
    estimate = pair_join_rows(left_freq, right_freq)
    return estimate <= row_cap


def safe_ratio(numerator, denominator):
    return float(numerator) / float(denominator) if denominator else math.nan


class Package8Tests(unittest.TestCase):
    def test_heavy_threshold_inclusive(self):
        self.assertTrue(is_heavy(10, 10))
        self.assertFalse(is_heavy(9, 10))

    def test_pair_join_cardinality(self):
        self.assertEqual(pair_join_rows(7, 9), 63)

    def test_negative_frequency_rejected(self):
        with self.assertRaises(ValueError):
            pair_join_rows(-1, 2)

    def test_row_cap_accepts_boundary(self):
        self.assertTrue(capped_candidate(10, 10, 100))

    def test_row_cap_rejects_excess(self):
        self.assertFalse(capped_candidate(11, 10, 100))

    def test_nonpositive_cap_rejected(self):
        with self.assertRaises(ValueError):
            capped_candidate(1, 1, 0)

    def test_safe_ratio_zero_denominator(self):
        self.assertTrue(math.isnan(safe_ratio(1, 0)))
        self.assertEqual(safe_ratio(1, 4), 0.25)


if __name__ == "__main__":
    unittest.main()
