#!/usr/bin/env python3
"""Offline smoke test for the event extractor; does not require Spark or user data."""
from __future__ import annotations
import csv
import json
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
EXTRACTOR = HERE / "extract_event_metrics.py"


def write_csv(path: Path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def main():
    gid = "bd03key.smoke.key1.NO_CHANGE_SHUFFLE.measured.1"
    with tempfile.TemporaryDirectory(prefix="bd03_event_selftest_") as tmp:
        root = Path(tmp)
        event_dir = root / "logs/spark-events-local/per_key_group_v1"
        event_dir.mkdir(parents=True)
        run_file = root / "results/per_key_group_benchmark_v1/per_key_group_runs.csv"
        write_csv(run_file, ["dataset", "key", "strategy", "run_type", "run_number", "job_group_id"], [
            {"dataset": "smoke", "key": "1", "strategy": "NO_CHANGE_SHUFFLE", "run_type": "MEASURED", "run_number": "1", "job_group_id": gid}
        ])
        events = [
            {"Event": "SparkListenerApplicationStart", "App ID": "local-smoke", "Timestamp": 1000},
            {"Event": "SparkListenerJobStart", "Job ID": 1, "Time": 1001, "Stage IDs": [0], "Properties": {"spark.jobGroup.id": gid}},
            {"Event": "SparkListenerTaskEnd", "Stage ID": 0, "Stage Attempt ID": 0, "Task End Reason": {"Reason": "Success"}, "Task Info": {"Task ID": 1, "Index": 0, "Attempt": 0, "Launch Time": 1010, "Finish Time": 1020}, "Task Metrics": {"Executor Run Time": 9, "Executor CPU Time": 8000000, "JVM GC Time": 0, "Shuffle Read Metrics": {"Remote Bytes Read": 100, "Local Bytes Read": 20, "Total Records Read": 4}, "Shuffle Write Metrics": {"Shuffle Bytes Written": 50, "Shuffle Records Written": 2}, "Input Metrics": {"Bytes Read": 200, "Records Read": 10}, "Output Metrics": {"Bytes Written": 30, "Records Written": 2}, "Memory Bytes Spilled": 0, "Disk Bytes Spilled": 0, "Peak Execution Memory": 500}},
            {"Event": "SparkListenerJobEnd", "Job ID": 1, "Completion Time": 1021, "Job Result": {"Result": "JobSucceeded"}},
            {"Event": "SparkListenerApplicationEnd", "Timestamp": 1030},
        ]
        with (event_dir / "local-smoke").open("w", encoding="utf-8") as f:
            for event in events:
                f.write(json.dumps(event) + "\n")

        output = "results/per_key_group_benchmark_v1/event_extraction_v1"
        result = subprocess.run(
            [sys.executable, str(EXTRACTOR), "--project-root", str(root), "--output-dir", output],
            text=True, capture_output=True,
        )
        if result.returncode != 0:
            raise RuntimeError(result.stdout + "\n" + result.stderr)

        metrics = root / output / "per_key_group_event_metrics.csv"
        with metrics.open("r", newline="", encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
        if len(rows) != 1 or rows[0]["metric_status"] != "PASS":
            raise RuntimeError("Self-test output row/status incorrect.")
        row = rows[0]
        expected = {
            "shuffle_read_bytes": "120.0",
            "shuffle_write_bytes": "50.0",
            "shuffle_records_read": "4.0",
            "shuffle_records_written": "2.0",
            "executor_run_time_ms": "9.0",
            "executor_cpu_time_ns": "8000000.0",
        }
        for field, value in expected.items():
            if row[field] != value:
                raise RuntimeError(f"Self-test {field}: expected {value}, got {row[field]}")

    print("PASS: offline event extractor self-test.")
    print("Verified job-group mapping, task parsing, shuffle, CPU and runtime metrics.")


if __name__ == "__main__":
    main()
