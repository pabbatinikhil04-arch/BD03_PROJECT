import csv
import json
import tempfile
import unittest
import sys
from pathlib import Path

# Import the module from this package's own scripts directory. The project root
# also contains a top-level `scripts` package, which can shadow this package
# when tests run from a larger project checkout.
PACKAGE_SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(PACKAGE_SCRIPTS))
from package11_core import audit_results, load_and_validate, positive_float, main


class Package11Tests(unittest.TestCase):
    def test_positive_float_accepts_positive(self):
        self.assertEqual(positive_float("0.25", "x"), 0.25)

    def test_positive_float_rejects_zero(self):
        with self.assertRaises(ValueError):
            positive_float("0", "x")

    def test_positive_float_rejects_nan(self):
        with self.assertRaises(ValueError):
            positive_float("nan", "x")

    def test_audit_winner_and_regret(self):
        rows = []
        for strategy, value in [("DEFAULT", 1.1), ("AQE", 1.0), ("BROADCAST", 1.2), ("REPARTITION", 1.5), ("SALTED", 1.05)]:
            rows.append({"workload": "3WAY_INFO_TYPE", "strategy": strategy,
                         "median_runtime_seconds": value, "q1_seconds": value * .9,
                         "q3_seconds": value * 1.1, "measured_runs": 5,
                         "output_groups": 12, "all_correct": True, "output_checksum": "abc"})
        result = audit_results({}, rows)
        self.assertEqual(result["winners"]["3WAY_INFO_TYPE"], "AQE")
        policy = next(x for x in result["policy_rows"] if x["fixed_policy"] == "DEFAULT")
        self.assertAlmostEqual(policy["mean_regret_pct"], 10.0)

    def _make_run(self, root):
        root.mkdir(parents=True)
        summary = {"status": "PASS_JOB_MULTIWAY_JOIN_GROUPBY_BENCHMARK", "spark_version": "3.5.7"}
        (root / "package10_summary.json").write_text(json.dumps(summary), encoding="utf-8")
        strategies = ["DEFAULT", "AQE", "BROADCAST", "REPARTITION", "SALTED"]
        with (root / "multiway_benchmark_summary.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["workload", "strategy", "measured_runs", "median_runtime_seconds", "q1_seconds", "q3_seconds", "output_groups", "output_checksum"])
            w.writeheader()
            for workload in ["3WAY_INFO_TYPE", "4WAY_KEYWORD"]:
                for i, strategy in enumerate(strategies):
                    value = 1.0 + i * .1
                    w.writerow({"workload": workload, "strategy": strategy, "measured_runs": 5,
                                "median_runtime_seconds": value, "q1_seconds": value * .9,
                                "q3_seconds": value * 1.1, "output_groups": 8, "output_checksum": "abc"})
        with (root / "multiway_correctness_validation.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["workload", "strategy", "mismatched_groups", "correctness"])
            w.writeheader()
            for workload in ["3WAY_INFO_TYPE", "4WAY_KEYWORD"]:
                for strategy in strategies:
                    w.writerow({"workload": workload, "strategy": strategy, "mismatched_groups": 0, "correctness": "PASS"})

    def test_load_validate_pass(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "run"
            self._make_run(p)
            _, rows, _ = load_and_validate(p)
            self.assertEqual(len(rows), 10)

    def test_load_validate_rejects_missing_correctness(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "run"
            self._make_run(p)
            (p / "multiway_correctness_validation.csv").write_text("workload,strategy,mismatched_groups,correctness\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                load_and_validate(p)

    def test_load_validate_rejects_wrong_checksum_row_count(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "run"
            self._make_run(p)
            with (p / "multiway_benchmark_summary.csv").open("a", encoding="utf-8") as f:
                f.write("3WAY_INFO_TYPE,DEFAULT,5,1.0,0.9,1.1,8,abc\n")
            with self.assertRaises(ValueError):
                load_and_validate(p)

    def test_load_validate_rejects_failed_correctness(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "run"
            self._make_run(p)
            path = p / "multiway_correctness_validation.csv"
            with path.open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            rows[0]["correctness"] = "FAIL"
            with path.open("w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=rows[0].keys()); w.writeheader(); w.writerows(rows)
            with self.assertRaises(ValueError):
                load_and_validate(p)

    def test_load_validate_rejects_incomplete_strategy_set(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "run"
            self._make_run(p)
            path = p / "multiway_benchmark_summary.csv"
            with path.open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            rows = [r for r in rows if not (r["workload"] == "3WAY_INFO_TYPE" and r["strategy"] == "SALTED")]
            with path.open("w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=rows[0].keys()); w.writeheader(); w.writerows(rows)
            with self.assertRaises(ValueError):
                load_and_validate(p)

    def test_summary_marks_no_trained_selector(self):
        # The core intentionally creates empirical labels but no predictive model.
        rows = []
        for strategy in ["DEFAULT", "AQE", "BROADCAST", "REPARTITION", "SALTED"]:
            rows.append({"workload": "4WAY_KEYWORD", "strategy": strategy,
                         "median_runtime_seconds": 1 + ["DEFAULT", "AQE", "BROADCAST", "REPARTITION", "SALTED"].index(strategy),
                         "q1_seconds": 0.9, "q3_seconds": 1.1, "measured_runs": 5,
                         "output_groups": 10, "all_correct": True, "output_checksum": "x"})
        result = audit_results({}, rows)
        self.assertEqual(result["observation_count"], 5)

    def test_main_writes_expected_artifacts(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            run = root / "results" / "job_multiway_groupby_v1" / "run_20261226_043851"
            self._make_run(run)
            output = main(root)
            self.assertTrue((output / "package11_summary.json").is_file())
            self.assertTrue((output / "selector_training_dataset.csv").is_file())
            result = json.loads((output / "package11_summary.json").read_text(encoding="utf-8"))
            self.assertEqual(result["status"], "PASS_PACKAGE11_SELECTOR_CALIBRATION_AUDIT")
            self.assertFalse(result["trained_selector_created"])


if __name__ == "__main__":
    unittest.main()
