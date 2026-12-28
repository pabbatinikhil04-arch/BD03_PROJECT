import unittest
from package16_core import compute_join_weights, hash_assignments, evaluate_assignments, build_bpag_plan

class Package16Tests(unittest.TestCase):
    def test_compute_join_weights_product_on_common_keys(self):
        counts = {"a": {"1": 2, "2": 3}, "b": {"1": 5, "3": 9}, "c": {"1": 7, "2": 1}}
        self.assertEqual(compute_join_weights(counts, ["a", "b", "c"]), {"1": 70})

    def test_sampled_fractional_estimates_are_not_truncated(self):
        counts = {"a": {"1": 10.5}, "b": {"1": 2.25}}
        self.assertAlmostEqual(compute_join_weights(counts, ["a", "b"])["1"], 23.625)

    def test_empty_common_key_set(self):
        counts = {"a": {"1": 2}, "b": {"2": 3}}
        self.assertEqual(compute_join_weights(counts, ["a", "b"]), {})

    def test_negative_counts_rejected(self):
        with self.assertRaises(ValueError):
            compute_join_weights({"a": {"1": -1}}, ["a"])

    def test_hash_assignments_bounded(self):
        out = hash_assignments({"1": 10, "2": 20}, 36)
        self.assertTrue(all(0 <= p < 36 for p in out.values()))

    def test_load_conservation_and_fallback(self):
        exact = {"1": 100, "2": 50, "3": 25}
        rows, metrics = evaluate_assignments(exact, {"1": 0}, 4, True)
        self.assertEqual(sum(r["exact_join_work"] for r in rows), 175)
        self.assertEqual(metrics["sampled_key_fallback_count"], 2)
        self.assertTrue(metrics["load_conservation_pass"])

    def test_single_key_lower_bound(self):
        _, metrics = evaluate_assignments({"hot": 90, "cold": 10}, {"hot": 0, "cold": 1}, 10, False)
        self.assertAlmostEqual(metrics["single_key_lower_bound_max_to_mean"], 9.0)

    def test_bpag_plan_assigns_all_estimated_keys(self):
        weights = {str(i): (i + 1) * 10 for i in range(8)}
        plan = build_bpag_plan(weights, 12, seed=42)
        self.assertEqual(set(plan["all_assignments"]), set(weights))
        self.assertTrue(all(0 <= int(x) < 12 for x in plan["all_assignments"].values()))

    def test_bpag_plan_deterministic(self):
        weights = {str(i): (i + 1) * 10 for i in range(8)}
        a = build_bpag_plan(weights, 12, seed=42)
        b = build_bpag_plan(weights, 12, seed=42)
        self.assertEqual(a["all_assignments"], b["all_assignments"])

    def test_empty_plan_returns_none(self):
        self.assertIsNone(build_bpag_plan({}, 12))

if __name__ == "__main__":
    unittest.main()
