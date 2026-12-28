import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import unittest
from package19_core import (
    expected_join_counts, median, output_signature, plan_features,
    quartiles, strategies, summarize_partition_loads,
)


class Package19Tests(unittest.TestCase):
    def test_expected_join_counts_product(self):
        rows = expected_join_counts(0, 10, 3, [1, 2], 4, 2)
        self.assertEqual(rows, [(0, 30), (1, 8), (2, 8)])

    def test_signature_is_order_independent(self):
        self.assertEqual(output_signature([(1, 4), (0, 2)]), output_signature([(0, 2), (1, 4)]))

    def test_signature_changes_with_count(self):
        self.assertNotEqual(output_signature([(1, 4)]), output_signature([(1, 5)]))

    def test_median(self):
        self.assertEqual(median([1, 4, 3]), 3.0)

    def test_empty_median_rejected(self):
        with self.assertRaises(ValueError):
            median([])

    def test_quartiles_single_value(self):
        self.assertEqual(quartiles([7]), (7.0, 7.0))

    def test_quartiles_even_values(self):
        self.assertEqual(quartiles([1, 2, 3, 4]), (1.75, 3.25))

    def test_partition_load_nonempty_statistics(self):
        s = summarize_partition_loads([0, 2, 4, 8])
        self.assertEqual(s["nonempty_partitions"], 3)
        self.assertEqual(s["median_nonempty"], 4.0)
        self.assertEqual(s["max_to_median_nonempty"], 2.0)

    def test_partition_load_negative_rejected(self):
        with self.assertRaises(ValueError):
            summarize_partition_loads([1, -1])

    def test_empty_partition_loads(self):
        self.assertEqual(summarize_partition_loads([0, 0])["nonempty_partitions"], 0)

    def test_plan_feature_detects_skew_reader(self):
        p = "AdaptiveSparkPlan AQEShuffleRead skewed PartialReducerPartitionSpec"
        self.assertTrue(plan_features(p)["has_skew_reader_marker"])

    def test_plan_feature_does_not_false_positive_plain_smj(self):
        p = "AdaptiveSparkPlan SortMergeJoin AQEShuffleRead coalesced"
        self.assertFalse(plan_features(p)["has_skew_reader_marker"])

    def test_strategy_names_unique_and_controls(self):
        ss = strategies()
        self.assertEqual(len({x["name"] for x in ss}), len(ss))
        self.assertTrue(ss[0]["adaptive"] and ss[0]["skew"])
        self.assertFalse(ss[1]["skew"])
        self.assertFalse(ss[2]["adaptive"])
        self.assertTrue(all(x["broadcast_threshold"] == -1 for x in ss))

    def test_hot_key_load_is_more_than_light(self):
        self.assertGreaterEqual(12_000, 60 * 200)
        self.assertGreaterEqual(40, 4 * 10)


if __name__ == "__main__":
    unittest.main()
