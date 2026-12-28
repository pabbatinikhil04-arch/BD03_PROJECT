import json
import tempfile
import unittest
from pathlib import Path
from package14_core import extract_event_metrics, median_cost_profiles, build_validation, clear_job_group


class Package14CoreTests(unittest.TestCase):
    def _write_events(self, folder: Path):
        events = [
            {"Event": "SparkListenerLogStart", "Spark Version": "3.5.7"},
            {"Event": "SparkListenerJobStart", "Job ID": 1, "Stage IDs": [7],
             "Properties": {"spark.jobGroup.id": "g1"}},
            {"Event": "SparkListenerTaskEnd", "Stage ID": 7, "Stage Attempt ID": 0,
             "Task Info": {"Task ID": 22, "Index": 0, "Attempt": 0, "Successful": True, "Finish Time": 100},
             "Task Metrics": {"Executor Run Time": 20, "Executor CPU Time": 30000000,
                 "JVM GC Time": 2, "Memory Bytes Spilled": 3, "Disk Bytes Spilled": 4,
                 "Peak Execution Memory": 5, "Input Metrics": {"Bytes Read": 6},
                 "Output Metrics": {"Bytes Written": 7},
                 "Shuffle Read Metrics": {"Remote Bytes Read": 8, "Local Bytes Read": 9, "Fetch Wait Time": 10},
                 "Shuffle Write Metrics": {"Shuffle Bytes Written": 11, "Shuffle Write Time": 12000000}}},
            # Duplicate speculative success for the same partition must not be double-counted.
            {"Event": "SparkListenerTaskEnd", "Stage ID": 7, "Stage Attempt ID": 0,
             "Task Info": {"Task ID": 23, "Index": 0, "Attempt": 1, "Successful": True, "Finish Time": 120},
             "Task Metrics": {"Executor Run Time": 99}},
            {"Event": "SparkListenerJobEnd", "Job ID": 1},
        ]
        p = folder / "eventlog"
        p.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")
        return p

    def test_extracts_metrics_by_job_group(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp); self._write_events(folder)
            runs = [{"job_group_id": "g1", "workload": "w", "cohort": "LOW_EXPANSION",
                     "strategy": "AQE", "run_type": "MEASURED", "run_number": 1}]
            rows, audit, meta = extract_event_metrics(folder, runs)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["mapping_status"], "PASS")
            self.assertEqual(rows[0]["successful_task_count"], 1)
            self.assertEqual(rows[0]["shuffle_read_bytes"], 17)
            self.assertEqual(rows[0]["shuffle_write_bytes"], 11)
            self.assertEqual(rows[0]["executor_cpu_time_ms"], 30)
            self.assertEqual(rows[0]["executor_run_time_ms"], 20)
            self.assertEqual(meta["job_group_count_mapped_to_tasks"], 1)
            self.assertEqual(audit[0]["mapped_jobs"], 1)

    def test_detects_missing_group_mapping(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "eventlog").write_text(json.dumps({"Event": "SparkListenerJobStart", "Job ID": 1,
                "Stage IDs": [1], "Properties": {}}) + "\n", encoding="utf-8")
            runs = [{"job_group_id": "g1", "workload": "w", "cohort": "LOW_EXPANSION",
                     "strategy": "DEFAULT", "run_type": "WARMUP", "run_number": 0}]
            rows, _audit, _meta = extract_event_metrics(folder, runs)
            self.assertEqual(rows[0]["mapping_status"], "MISSING_JOB_GROUP")

    def test_stage_ambiguity_is_flagged(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            events = [
                {"Event": "SparkListenerJobStart", "Job ID": 1, "Stage IDs": [4], "Properties": {"spark.jobGroup.id": "g1"}},
                {"Event": "SparkListenerJobStart", "Job ID": 2, "Stage IDs": [4], "Properties": {"spark.jobGroup.id": "g2"}},
            ]
            (folder / "eventlog").write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")
            runs = [{"job_group_id": "g1", "workload": "w", "cohort": "LOW_EXPANSION",
                     "strategy": "DEFAULT", "run_type": "WARMUP", "run_number": 0}]
            rows, _audit, _meta = extract_event_metrics(folder, runs)
            self.assertEqual(rows[0]["mapping_status"], "AMBIGUOUS_STAGE_MAPPING")

    def test_cost_profile_uses_measured_actions_only(self):
        base = {"workload": "w", "cohort": "LOW_EXPANSION", "strategy": "AQE", "mapping_status": "PASS"}
        rows = [dict(base, run_type="WARMUP", executor_run_time_ms=2),
                dict(base, run_type="MEASURED", executor_run_time_ms=10),
                dict(base, run_type="MEASURED", executor_run_time_ms=20)]
        prof = median_cost_profiles(rows)
        self.assertEqual(prof[0]["measured_action_count"], 2)
        self.assertEqual(prof[0]["median_executor_run_time_ms"], 15)

    def test_validation_fails_incomplete_mapping(self):
        runs = [{"job_group_id": "g1"}]
        metrics = [{"job_group_id": "g1", "mapping_status": "MISSING_JOB_GROUP"}]
        checks = build_validation(runs, metrics, [], 0)
        self.assertFalse(next(r for r in checks if r["check"] == "every_action_has_job_group_and_successful_tasks")["passed"])

    def test_clear_job_group_uses_supported_local_property_api(self):
        class FakeSparkContext:
            def __init__(self):
                self.calls = []

            def setLocalProperty(self, key, value):
                self.calls.append((key, value))

        sc = FakeSparkContext()
        clear_job_group(sc)
        self.assertEqual(sc.calls, [
            ("spark.jobGroup.id", None),
            ("spark.job.description", None),
            ("spark.job.interruptOnCancel", None),
        ])


if __name__ == "__main__":
    unittest.main()
