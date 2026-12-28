#!/usr/bin/env python3
"""Strictly validate the per-key-group benchmark and extracted Spark event metrics."""
from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from datetime import datetime, timezone


def load_csv(path: Path):
    if not path.is_file():
        raise FileNotFoundError(f"Required output is missing: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            raise ValueError(f"Missing CSV header: {path}")
        return list(reader)


def as_int(value, default=0):
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def as_float(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", type=Path, required=True)
    parser.add_argument("--benchmark-dir", default="results/per_key_group_benchmark_v1")
    parser.add_argument("--event-output-dir", default="results/per_key_group_benchmark_v1/event_extraction_v1")
    args = parser.parse_args()

    root = args.project_root.resolve()
    benchmark = root / args.benchmark_dir
    event_output = root / args.event_output_dir

    errors = []
    warnings = []
    checks = []

    def check(name, passed, detail, fatal=True):
        checks.append({"check": name, "status": "PASS" if passed else ("FAIL" if fatal else "WARNING"), "detail": detail})
        if not passed:
            (errors if fatal else warnings).append(f"{name}: {detail}")

    runs = load_csv(benchmark / "per_key_group_runs.csv")
    validation = load_csv(benchmark / "per_key_group_validation.csv")
    summaries = load_csv(benchmark / "per_key_group_strategy_summary.csv")
    winners = load_csv(benchmark / "per_key_group_exhaustive_best.csv")
    plans = load_csv(benchmark / "physical_plan_audit.csv")
    events = load_csv(event_output / "per_key_group_event_metrics.csv")
    event_metric_file = event_output / "per_key_group_event_metrics.csv"
    with event_metric_file.open("r", newline="", encoding="utf-8-sig") as metric_handle:
        event_metric_columns = set(next(csv.reader(metric_handle), []))
    audit_rows = load_csv(event_output / "event_log_mapping_audit.csv")
    if len(audit_rows) != 1:
        raise ValueError("Event-log audit CSV must contain exactly one row.")
    audit = audit_rows[0]

    measured = [r for r in runs if r.get("run_type") == "MEASURED"]
    warmups = [r for r in runs if r.get("run_type") == "WARMUP"]
    expected_groups = {(r["dataset"], r["key"]) for r in winners}
    strategies = {r["strategy"] for r in summaries}
    expected_strategies = {"NO_CHANGE_SHUFFLE", "BROADCAST_JOIN", "SALTED_AGG_8", "EXACT_FREQ_SPLIT_AGG"}

    check("Run row count", len(runs) == 624, f"found {len(runs)}; expected 624")
    check("Measured run count", len(measured) == 520, f"found {len(measured)}; expected 520")
    check("Warm-up run count", len(warmups) == 104, f"found {len(warmups)}; expected 104")
    check("Correctness validation count", len(validation) == 104, f"found {len(validation)}; expected 104")
    check("Strategy summary count", len(summaries) == 104, f"found {len(summaries)}; expected 104")
    check("Exhaustive winner count", len(winners) == 26, f"found {len(winners)}; expected 26")
    check("Physical plan count", len(plans) == 104, f"found {len(plans)}; expected 104")
    check("Four strategy set", strategies == expected_strategies, f"found strategies: {sorted(strategies)}")

    run_ids = [r.get("job_group_id", "") for r in runs]
    check("Unique job group IDs", len(run_ids) == len(set(run_ids)), f"unique IDs {len(set(run_ids))} / {len(run_ids)}")
    validation_failures = [r for r in validation if r.get("validation_status") != "PASS" or as_int(r.get("correctness_mismatches")) != 0]
    check("Strategy result correctness", not validation_failures, f"failed validation rows: {len(validation_failures)}")
    bad_run_rows = [r for r in runs if as_int(r.get("correctness_mismatches")) != 0 or r.get("validation_status") != "PASS"]
    check("Run-level correctness", not bad_run_rows, f"failed run rows: {len(bad_run_rows)}")

    summary_counts = Counter((r["dataset"], r["key"]) for r in summaries)
    check("Four strategies per key", bool(expected_groups) and all(summary_counts[g] == 4 for g in expected_groups), f"key groups={len(expected_groups)}; combinations={len(summaries)}")
    bad_measured_counts = [r for r in summaries if as_int(r.get("measured_runs")) != 5]
    check("Five measured runs per strategy", not bad_measured_counts, f"bad summary rows: {len(bad_measured_counts)}")

    plan_failures = [r for r in plans if r.get("plan_check") == "FAIL"]
    check("Physical-plan audit", not plan_failures, f"failed plan rows: {len(plan_failures)}")
    broadcast_rows = [r for r in plans if r.get("strategy") == "BROADCAST_JOIN"]
    check("Broadcast plan evidence", len(broadcast_rows) == 26 and all(str(r.get("broadcast_hash_join", "")).lower() == "true" for r in broadcast_rows), f"BroadcastHashJoin rows: {sum(str(r.get('broadcast_hash_join', '')).lower() == 'true' for r in broadcast_rows)} / {len(broadcast_rows)}")

    check("Event metric rows", len(events) == 624, f"found {len(events)}; expected 624")
    event_ids = [r.get("job_group_id", "") for r in events]
    check("Unique event job group IDs", len(event_ids) == len(set(event_ids)), f"unique IDs {len(set(event_ids))} / {len(event_ids)}")
    run_id_set = set(run_ids)
    event_id_set = set(event_ids)
    missing_event_ids = sorted(run_id_set - event_id_set)
    extra_event_ids = sorted(event_id_set - run_id_set)
    check("Run/event job group alignment", not missing_event_ids and not extra_event_ids, f"missing event IDs={len(missing_event_ids)}; extra IDs={len(extra_event_ids)}")

    no_metric_rows = [r for r in events if r.get("metric_status") != "PASS" or as_int(r.get("successful_task_count")) <= 0]
    check("Mapped task metrics for every group", not no_metric_rows, f"groups without mapped task metrics: {len(no_metric_rows)}")
    check("Extractor group mapping audit", as_int(audit.get("job_groups_without_metrics")) == 0 and as_int(audit.get("ambiguous_successful_tasks")) == 0, f"groups without metrics={audit.get('job_groups_without_metrics')}; ambiguous tasks={audit.get('ambiguous_successful_tasks')}")
    check("Invalid event JSON lines", as_int(audit.get("invalid_json_lines")) == 0, f"invalid lines={audit.get('invalid_json_lines')}", fatal=False)
    check("Completed event log", as_int(audit.get("inprogress_event_log_files")) == 0, f"in-progress files={audit.get('inprogress_event_log_files')}")

    required_metric_columns = {
        "job_group_id", "metric_status", "successful_task_count",
        "shuffle_read_bytes", "shuffle_write_bytes", "shuffle_records_read",
        "shuffle_records_written", "executor_run_time_ms", "executor_cpu_time_ns",
        "jvm_gc_time_ms", "memory_bytes_spilled", "disk_bytes_spilled",
        "max_peak_execution_memory_bytes", "input_bytes", "output_bytes",
        "max_stage_max_median_ratio",
    }
    missing_metric_columns = sorted(required_metric_columns - event_metric_columns)
    check("Event metric schema", not missing_metric_columns, f"missing columns: {missing_metric_columns}")

    numeric_fields = [
        "executor_run_time_ms", "executor_cpu_time_ns", "shuffle_read_bytes",
        "shuffle_write_bytes", "shuffle_records_read", "shuffle_records_written",
        "memory_bytes_spilled", "disk_bytes_spilled", "max_peak_execution_memory_bytes",
        "input_bytes", "output_bytes", "max_stage_max_median_ratio",
    ]
    for field in numeric_fields:
        bad = [r for r in events if as_float(r.get(field), -1) < 0]
        check(f"Non-negative {field}", not bad, f"negative/invalid rows={len(bad)}")

    for field in ["shuffle_read_bytes", "shuffle_write_bytes", "executor_run_time_ms", "executor_cpu_time_ns"]:
        total = sum(as_float(r.get(field)) for r in events)
        check(f"Metric populated: {field}", total > 0, f"total={total:.3f}", fatal=False)

    report_lines = [
        "BD-03 EVENT EXTRACTION AND VALIDATION REPORT",
        "Generated UTC: " + datetime.now(timezone.utc).isoformat(),
        f"Project root: {root}",
        "",
        f"Benchmark runs: {len(runs)} (measured={len(measured)}, warmup={len(warmups)})",
        f"Strategy validation rows: {len(validation)}",
        f"Strategy summary rows: {len(summaries)}",
        f"Oracle groups: {len(winners)}",
        f"Event metric rows: {len(events)}",
        f"Spark event files: {audit.get('event_log_files')}",
        f"Successful task events: {audit.get('successful_task_events')}",
        f"Mapped job groups: {audit.get('job_groups_with_metrics')}/{audit.get('benchmark_job_groups')}",
        f"Unmapped tasks: {audit.get('unmapped_successful_tasks')}",
        f"Ambiguous tasks: {audit.get('ambiguous_successful_tasks')}",
        "",
        "CHECK RESULTS",
    ]
    for row in checks:
        report_lines.append(f"[{row['status']}] {row['check']}: {row['detail']}")
    if warnings:
        report_lines += ["", "WARNINGS"] + warnings
    if errors:
        report_lines += ["", "FAILURES"] + errors
    report_lines += ["", "FINAL STATUS: " + ("PASS" if not errors else "FAIL")]

    report_path = event_output / "event_metrics_validation_report.txt"
    report_path.write_text("\n".join(report_lines) + "\n", encoding="utf-8")

    checks_path = event_output / "event_metrics_validation_checks.csv"
    with checks_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["check", "status", "detail"])
        writer.writeheader()
        writer.writerows(checks)

    manifest = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "project_root": str(root),
        "benchmark_dir": str(benchmark),
        "event_output_dir": str(event_output),
        "run_rows": len(runs),
        "measured_runs": len(measured),
        "warmup_runs": len(warmups),
        "oracle_groups": len(winners),
        "event_metric_rows": len(events),
        "checks_passed": sum(x["status"] == "PASS" for x in checks),
        "checks_failed": sum(x["status"] == "FAIL" for x in checks),
        "checks_warning": sum(x["status"] == "WARNING" for x in checks),
        "final_status": "PASS" if not errors else "FAIL",
    }
    (event_output / "event_metrics_manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )

    print("\n".join(report_lines))
    print("\nSaved:", report_path)
    print("Saved:", checks_path)
    print("Saved:", event_output / "event_metrics_manifest.json")
    return 0 if not errors else 2


if __name__ == "__main__":
    raise SystemExit(main())
