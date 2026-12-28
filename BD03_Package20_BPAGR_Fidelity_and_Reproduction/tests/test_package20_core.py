import math
import sys
from pathlib import Path
import unittest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(SCRIPTS))
from bpag_r_core import (
    murmurhash3_32, step_size_sample, estimate_key_distribution,
    calculate_partition_count, assign_high_weight_keys,
    assign_low_weight_keys, build_partition_plan,
)
from package20_core import load_metrics, median, stable_signature, audit_findings


class Package20Tests(unittest.TestCase):
    def test_murmurhash_known_vector(self):
        self.assertEqual(murmurhash3_32("foo"), 0xF6A5C420)

    def test_step_sampler_deterministic(self):
        parts = [[1, 1, 2, 2, 2, 3, 4, 4] for _ in range(4)]
        self.assertEqual(step_size_sample(parts, .15, seed=33), step_size_sample(parts, .15, seed=33))

    def test_step_sampler_rejects_invalid_rate(self):
        with self.assertRaises(ValueError):
            step_size_sample([[1, 2]], 0)

    def test_step_sampler_mu_constraints(self):
        with self.assertRaises(ValueError):
            step_size_sample([[1, 2]], .1, mu1=.1, mu2=.2)

    def test_estimator_scales_by_sample_rate(self):
        self.assertEqual(estimate_key_distribution({1: 3, 2: 2}, .1), {1: 30.0, 2: 20.0})

    def test_estimator_rejects_zero_rate(self):
        with self.assertRaises(ValueError):
            estimate_key_distribution({1: 2}, 0)

    def test_partition_count_positive(self):
        out = calculate_partition_count(1000, 4, 2, 300)
        self.assertGreater(out["partition_count"], 0)
        self.assertEqual(out["cluster_cores"], 8)

    def test_high_key_assignment_conserves_frequency(self):
        counts = {"A": 100, "B": 60, "C": 30}
        mapping, loads = assign_high_weight_keys(counts, 4, tolerance=.92, total_weight=240)
        self.assertEqual(set(mapping), set(counts))
        self.assertAlmostEqual(sum(loads), sum(counts.values()))
        self.assertTrue(all(0 <= p < 4 for p in mapping.values()))

    def test_low_key_assignment_conserves_frequency(self):
        low = {f"k{i}": 2 for i in range(20)}
        mapping, loads, conflicts = assign_low_weight_keys(low, [10, 10, 10, 10], tolerance=.97, seed=3)
        self.assertEqual(set(mapping), set(low))
        self.assertAlmostEqual(sum(loads), 80.0)
        self.assertTrue(all(0 <= p < 4 for p in mapping.values()))

    def test_complete_plan_assigns_every_key(self):
        counts = {"A": 1000, "B": 500, "C": 200, "D": 100, "E": 20}
        plan = build_partition_plan(counts, 8, sample_rate=1.0, seed=11)
        self.assertEqual(set(plan["all_assignments"]), set(counts))
        self.assertEqual(len(plan["all_assignments"]), len(counts))

    def test_load_metrics_conservation(self):
        m = load_metrics([10, 20, 30, 40], 100, 40)
        self.assertTrue(m["load_conservation"])
        self.assertAlmostEqual(m["max_to_mean"], 1.6)

    def test_load_metrics_rejects_negative(self):
        with self.assertRaises(ValueError):
            load_metrics([1, -1], 0, 0)

    def test_median_and_empty(self):
        self.assertEqual(median([1, 5, 3, 4]), 3.5)
        with self.assertRaises(ValueError):
            median([])

    def test_signature_order_independent(self):
        self.assertEqual(stable_signature({2: 3, 1: 4}), stable_signature({1: 4, 2: 3}))
        self.assertNotEqual(stable_signature({1: 4}), stable_signature({1: 5}))

    def test_fidelity_audit_covers_algorithms(self):
        findings = audit_findings()
        joined = " ".join(x["component"] for x in findings)
        for token in ("Algorithm 1", "Algorithm 2", "Algorithm 3", "Algorithm 4", "Algorithm 5", "Equations 9-11"):
            self.assertIn(token, joined)
        self.assertEqual(len(findings), 6)


if __name__ == "__main__":
    unittest.main(verbosity=2)
