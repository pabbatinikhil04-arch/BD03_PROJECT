import sys
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(SCRIPTS))
from package13_core import build_workload_rows, grouped_loco, policy_metrics, validate_inputs


class Package13Tests(unittest.TestCase):
    def setUp(self):
        self.features = []
        self.benchmark = []
        self.correctness = []
        self.summary = {
            "status": "PASS_PACKAGE12_EXPANDED_JOB_WORKLOAD_MATRIX",
            "workload_instance_count": 18,
            "benchmark_summary_rows": 90,
            "correctness_rows": 90,
            "correctness_failures": 0,
            "invalid_timer_rows": 0,
        }
        # Three cohorts, six workload templates each.
        for cohort in ("LOW_EXPANSION", "MID_EXPANSION", "HIGH_EXPANSION"):
            for i in range(6):
                w = f"W{i}_{cohort}"
                self.features.append({
                    "workload": w, "cohort": cohort, "join_arity": "3",
                    "group_by_key": "k", "selected_movie_ids": "8", "input_rows": "100",
                    "estimated_join_rows": "1000", "mean_per_movie_join_rows": "125",
                    "max_per_movie_join_rows": "200", "max_to_mean_join_rows": "1.6",
                    "output_groups": "5",
                })
                times = {"DEFAULT": 1.10, "AQE": 1.00, "BROADCAST": 1.20, "REPARTITION": 2.0, "SALTED": 1.3}
                if cohort == "MID_EXPANSION" and i == 0:
                    times["DEFAULT"] = 0.95
                for strategy, elapsed in times.items():
                    self.benchmark.append({
                        "workload": w, "cohort": cohort, "strategy": strategy,
                        "measured_runs": "5", "median_runtime_seconds": str(elapsed),
                        "all_correct": "True",
                    })
                    self.correctness.append({
                        "workload": w, "strategy": strategy,
                        "correctness": "PASS", "mismatched_groups": "0",
                        "reference_checksum": "abc", "candidate_checksum": "abc",
                    })

    def test_validation_accepts_complete_inputs(self):
        validate_inputs(self.summary, self.features, self.benchmark, self.correctness)

    def test_validation_rejects_missing_strategy(self):
        with self.assertRaises(ValueError):
            validate_inputs(self.summary, self.features, self.benchmark[:-1], self.correctness)

    def test_validation_rejects_checksum_mismatch(self):
        bad = [dict(r) for r in self.correctness]
        bad[0]["candidate_checksum"] = "wrong"
        with self.assertRaises(ValueError):
            validate_inputs(self.summary, self.features, self.benchmark, bad)

    def test_builds_18_workload_rows(self):
        rows = build_workload_rows(self.features, self.benchmark)
        self.assertEqual(len(rows), 18)
        self.assertEqual(rows[0]["empirical_winner"], "AQE")

    def test_policy_metrics(self):
        rows = build_workload_rows(self.features, self.benchmark)
        metrics = policy_metrics(rows, "AQE")
        self.assertEqual(metrics["workload_count"], 18)
        self.assertGreater(metrics["within_10pct_pct"], 99)

    def test_loco_has_three_folds_and_predictions(self):
        rows = build_workload_rows(self.features, self.benchmark)
        folds, predictions = grouped_loco(rows)
        self.assertEqual(len(folds), 3)
        self.assertEqual(len(predictions), 18)
        self.assertEqual({f["test_workload_count"] for f in folds}, {6})

    def test_loco_never_tests_on_training_cohort(self):
        rows = build_workload_rows(self.features, self.benchmark)
        folds, predictions = grouped_loco(rows)
        for fold in folds:
            self.assertEqual(fold["train_workload_count"], 12)
            self.assertEqual(fold["test_workload_count"], 6)

    def test_invalid_runtime_rejected(self):
        bad = [dict(r) for r in self.benchmark]
        bad[0]["median_runtime_seconds"] = "nan"
        with self.assertRaises(ValueError):
            validate_inputs(self.summary, self.features, bad, self.correctness)

    def test_failed_correctness_rejected(self):
        bad = [dict(r) for r in self.correctness]
        bad[0]["correctness"] = "FAIL"
        with self.assertRaises(ValueError):
            validate_inputs(self.summary, self.features, self.benchmark, bad)


if __name__ == "__main__":
    unittest.main()
