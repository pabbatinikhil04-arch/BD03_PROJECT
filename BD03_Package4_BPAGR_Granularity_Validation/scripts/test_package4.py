import unittest
from bpag_granularity import recommend_partitions, murmur3_32, build_key_partition_map


class Package4Tests(unittest.TestCase):
    def test_known_equation11_case_adjusts_to_3x_cores(self):
        plan = recommend_partitions(15012, 3179, 36)
        self.assertEqual(plan.raw_recommended_partitions, 15012)
        self.assertEqual(plan.adjusted_recommended_partitions, 108)
        self.assertEqual(plan.adjusted_gcd, 139)
        self.assertGreaterEqual(plan.adjusted_gcd, plan.phi_min_gcd)
        self.assertEqual(plan.adjusted_vmax, 3197)
        self.assertEqual(plan.adjusted_ap, 417)

    def test_equation11_is_positive_for_valid_input(self):
        plan = recommend_partitions(1000, 80, 8)
        self.assertGreater(plan.raw_recommended_partitions, 0)
        self.assertGreater(plan.adjusted_recommended_partitions, 0)

    def test_invalid_input_rejected(self):
        with self.assertRaises(ValueError):
            recommend_partitions(0, 10, 4)

    def test_murmurhash_stable(self):
        self.assertEqual(murmur3_32("movie-123"), murmur3_32("movie-123"))
        self.assertNotEqual(murmur3_32("movie-123"), murmur3_32("movie-124"))

    def test_all_keys_get_valid_partition(self):
        counts = {f"k{i}": (1000 if i == 0 else i + 1) for i in range(100)}
        mapping, diag = build_key_partition_map(counts, 12)
        self.assertEqual(set(mapping), set(counts))
        self.assertTrue(all(0 <= p < 12 for p in mapping.values()))
        self.assertGreater(diag["high_weight_key_count"], 0)

    def test_partition_map_is_deterministic(self):
        counts = {f"key{i}": i + 1 for i in range(50)}
        self.assertEqual(build_key_partition_map(counts, 9)[0], build_key_partition_map(counts, 9)[0])


if __name__ == "__main__":
    unittest.main(verbosity=2)
