import unittest
from aggregation_core import (
    aggregate_pairs, detection_scores, murmur3_32, partition_load_metrics,
    salt_for_row, select_top_keys,
)


class Package5Tests(unittest.TestCase):
    def test_top_key_selection_is_deterministic(self):
        counts = {0: 100, 1: 80, 2: 80, 3: 2, 4: 1}
        self.assertEqual(select_top_keys(counts, 5, 0.4), [0, 1])

    def test_top_key_selection_rejects_invalid_fraction(self):
        with self.assertRaises(ValueError):
            select_top_keys({1: 1}, 10, 0)

    def test_salt_is_stable_and_in_range(self):
        vals = [salt_for_row(i, 8) for i in range(1000)]
        self.assertTrue(all(0 <= x < 8 for x in vals))
        self.assertEqual(vals, [salt_for_row(i, 8) for i in range(1000)])
        self.assertGreater(len(set(vals)), 1)

    def test_aggregate_pairs_preserves_exact_sum(self):
        self.assertEqual(aggregate_pairs([(1, 1), (1, 1), (2, 1), (2, 4)]), {1: 2, 2: 5})

    def test_murmur_hash_is_stable(self):
        self.assertEqual(murmur3_32("42"), murmur3_32(42))
        self.assertEqual(murmur3_32("hello"), murmur3_32("hello"))

    def test_detection_scores(self):
        scores = detection_scores([1, 2, 3], [2, 3, 4])
        self.assertEqual(scores["true_positive"], 2)
        self.assertAlmostEqual(scores["precision"], 2 / 3)
        self.assertAlmostEqual(scores["recall"], 2 / 3)

    def test_partition_load_metrics(self):
        m = partition_load_metrics([0, 2, 4, 6])
        self.assertEqual(m["total_shuffle_records"], 12)
        self.assertEqual(m["nonempty_partitions"], 3)
        self.assertEqual(m["max_to_median_nonempty_ratio"], 1.5)


if __name__ == "__main__":
    unittest.main()
