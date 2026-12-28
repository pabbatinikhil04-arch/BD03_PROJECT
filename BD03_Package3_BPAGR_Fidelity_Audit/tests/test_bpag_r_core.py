import unittest
from src.bpag_r_core import (
    build_bpag_r_plan, murmurhash3_32, recommend_partition_count,
    step_size_sample_partition,
)


class BPAGRCoreTests(unittest.TestCase):
    def test_murmur_hash_is_stable(self):
        self.assertEqual(murmurhash3_32(b"bd03", 42), murmurhash3_32(b"bd03", 42))
        self.assertNotEqual(murmurhash3_32(b"bd03", 42), murmurhash3_32(b"bd03", 43))

    def test_step_sampler_returns_bounded_sample(self):
        rows = [f"k{i % 7}" for i in range(1000)]
        sampled = step_size_sample_partition(rows, 0.15, 7)
        self.assertEqual(len(sampled), 150)
        self.assertTrue(set(sampled).issubset(set(rows)))

    def test_equation_11_recommendation_positive(self):
        result = recommend_partition_count(150, 30, 12)
        self.assertEqual(result["ap"], 12)
        self.assertGreater(result["recommended_partitions"], 0)

    def test_plan_routes_every_key_to_valid_partition(self):
        freq = {f"k{i}": (1000 // (i + 1)) for i in range(100)}
        plan = build_bpag_r_plan(freq, 0.15, 36)
        for key in freq:
            p1 = plan.get_partition(key)
            p2 = plan.get_partition(key)
            self.assertEqual(p1, p2)
            self.assertGreaterEqual(p1, 0)
            self.assertLess(p1, 36)
        self.assertGreater(len(plan.high_weight_keys), 0)

    def test_collision_table_is_populated_when_slots_saturate(self):
        freq = {f"low_{i}": 1 for i in range(400)}
        plan = build_bpag_r_plan(freq, 1.0, 2, high_weight_percent=0.25, low_tol=0.95)
        self.assertGreater(len(plan.low_weight_keys), 0)
        for key, partition in plan.low_weight_keys.items():
            self.assertEqual(plan.get_partition(key), partition)

    def test_tolerance_ranges_are_checked(self):
        with self.assertRaises(ValueError):
            build_bpag_r_plan({"a": 10, "b": 2}, 0.15, 8, high_tol=0.99)


if __name__ == "__main__":
    unittest.main()
