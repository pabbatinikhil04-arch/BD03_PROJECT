import unittest
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from package7_core import (
    top_key_count, detection_scores, merge_salted_counts,
    wilcoxon_signed_rank_exact, holm_adjust,
)


class Package7CoreTests(unittest.TestCase):
    def test_top_key_count_and_cap(self):
        self.assertEqual(top_key_count(1000, 0.01), 10)
        self.assertEqual(top_key_count(1000000, 0.01), 5000)
        self.assertEqual(top_key_count(0, 0.01), 0)

    def test_top_key_count_rejects_bad_fraction(self):
        with self.assertRaises(ValueError):
            top_key_count(10, 0)

    def test_detection_scores(self):
        scores = detection_scores(["a", "b", "c"], ["a", "b", "d"])
        self.assertEqual(scores["true_positive"], 2)
        self.assertAlmostEqual(scores["precision"], 2 / 3)
        self.assertAlmostEqual(scores["recall"], 2 / 3)

    def test_salted_counts_merge_exactly(self):
        got = merge_salted_counts([("hot", 5), ("hot", 7), ("cold", 2)])
        self.assertEqual(got, {"hot": 12, "cold": 2})

    def test_negative_partial_count_rejected(self):
        with self.assertRaises(ValueError):
            merge_salted_counts([("x", -1)])

    def test_wilcoxon_identical_samples(self):
        result = wilcoxon_signed_rank_exact([1, 2, 3], [1, 2, 3])
        self.assertEqual(result["n_nonzero"], 0)
        self.assertEqual(result["p_value"], 1.0)

    def test_wilcoxon_exact_for_five_same_direction_differences(self):
        result = wilcoxon_signed_rank_exact([2, 3, 4, 5, 6], [1, 2, 3, 4, 5])
        self.assertEqual(result["n_nonzero"], 5)
        self.assertAlmostEqual(result["p_value"], 0.0625)

    def test_holm_is_monotone_and_restores_order(self):
        adjusted = holm_adjust([0.01, 0.04, 0.03])
        self.assertAlmostEqual(adjusted[0], 0.03)
        self.assertAlmostEqual(adjusted[1], 0.06)
        self.assertAlmostEqual(adjusted[2], 0.06)


if __name__ == "__main__":
    unittest.main()
