#!/usr/bin/env python3
"""Extract Spark task metrics and map them to BD-03 per-key benchmark job groups.

Uses only Python's standard library. It reads Spark event logs and the run manifest
produced by benchmark_per_key_groups_v1.py. It never starts Spark or changes inputs.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable


METRIC_FIELDS = [
    "dataset", "key", "strategy", "run_type", "run_number", "job_group_id",
    "job_count", "stage_count", "successful_task_count", "task_attempts_seen",
    "median_task_duration_ms", "q1_task_duration_ms", "q3_task_duration_ms",
    "max_task_duration_ms", "max_stage_max_median_ratio",
    "executor_run_time_ms", "executor_cpu_time_ns", "jvm_gc_time_ms",
    "shuffle_read_bytes", "shuffle_write_bytes", "shuffle_records_read",
    "shuffle_records_written", "input_records_read", "output_records_written",
    "memory_bytes_spilled", "disk_bytes_spilled",
    "max_peak_execution_memory_bytes", "input_bytes", "output_bytes",
    "mapped_stage_count", "metric_status",
]

AUDIT_FIELDS = [
    "event_log_files", "completed_event_log_files", "inprogress_event_log_files",
    "event_lines", "invalid_json_lines", "application_start_events",
    "application_end_events", "job_start_events", "job_end_events",
    "task_end_events", "successful_task_events", "unique_successful_tasks",
    "benchmark_job_groups", "job_groups_with_metrics", "job_groups_without_metrics",
    "unmapped_successful_tasks", "ambiguous_successful_tasks",
    "duplicate_successful_task_attempts_removed", "stage_count", "job_count",
]


def read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    if not path.is_file():
        raise FileNotFoundError(f"Required CSV not found: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError(f"CSV has no header: {path}")
        return list(reader.fieldnames), list(reader)


def write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def obj(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, list):
        try:
            return dict(value)
        except (TypeError, ValueError):
            return {}
    return {}


def num(value: Any) -> float:
    try:
        result = float(value)
        return result if math.isfinite(result) else 0.0
    except (TypeError, ValueError):
        return 0.0


def int_value(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def quantile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    # Linear interpolation, matching inclusive quartiles.
    position = (len(ordered) - 1) * q
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def is_success(reason: Any) -> bool:
    if isinstance(reason, str):
        return reason.strip().lower() in {"success", "successful"}
    if isinstance(reason, dict):
        label = reason.get("Reason", reason.get("reason", ""))
        return str(label).strip().lower() in {"success", "successful"}
    return False


def open_event_file(path: Path):
    # Spark event logs in this project are configured uncompressed. Detect gzip
    # anyway so the extractor fails gracefully if a compressed log is supplied.
    with path.open("rb") as probe:
        magic = probe.read(2)
    if magic == b"\x1f\x8b":
        return gzip.open(path, "rt", encoding="utf-8", errors="replace")
    return path.open("r", encoding="utf-8", errors="replace")


def discover_event_files(event_dir: Path) -> list[Path]:
    files = []
    for path in event_dir.rglob("*"):
        if not path.is_file():
            continue
        name = path.name
        if name.startswith(".") or name.endswith(".crc") or name.endswith(".tmp"):
            continue
        if path.stat().st_size == 0:
            continue
        files.append(path)
    return sorted(files)


def property_group(event: dict[str, Any]) -> str | None:
    properties = obj(event.get("Properties", event.get("properties", {})))
    value = properties.get("spark.jobGroup.id") or properties.get("spark.jobGroupId")
    return str(value) if value not in (None, "") else None


def parse_task(event: dict[str, Any]) -> dict[str, Any] | None:
    info = obj(event.get("Task Info", event.get("taskInfo", {})))
    metrics = obj(event.get("Task Metrics", event.get("taskMetrics", {})))
    reason = event.get("Task End Reason", event.get("taskEndReason"))
    if not is_success(reason):
        return None

    stage_id = event.get("Stage ID", event.get("stageId"))
    if stage_id is None:
        return None

    stage_attempt = int_value(event.get("Stage Attempt ID", event.get("stageAttemptId", 0)))
    index = info.get("Index", info.get("index"))
    if index is None:
        # Task ID is a fallback only; it prevents accidental collapse if Index
        # is absent, but normal Spark logs include Index.
        index = info.get("Task ID", info.get("taskId"))
    if index is None:
        return None

    launch = num(info.get("Launch Time", info.get("launchTime")))
    finish = num(info.get("Finish Time", info.get("finishTime")))
    duration = max(0.0, finish - launch) if finish >= launch else 0.0

    shuffle_read = obj(metrics.get("Shuffle Read Metrics", metrics.get("shuffleReadMetrics", {})))
    shuffle_write = obj(metrics.get("Shuffle Write Metrics", metrics.get("shuffleWriteMetrics", {})))
    input_metrics = obj(metrics.get("Input Metrics", metrics.get("inputMetrics", {})))
    output_metrics = obj(metrics.get("Output Metrics", metrics.get("outputMetrics", {})))

    return {
        "stage_id": int_value(stage_id),
        "stage_attempt": stage_attempt,
        "partition_index": str(index),
        "task_attempt": int_value(info.get("Attempt", info.get("attempt", 0))),
        "task_id": str(info.get("Task ID", info.get("taskId", ""))),
        "finish_time": finish,
        "duration_ms": duration,
        "executor_run_time_ms": num(metrics.get("Executor Run Time", metrics.get("executorRunTime"))),
        "executor_cpu_time_ns": num(metrics.get("Executor CPU Time", metrics.get("executorCpuTime"))),
        "jvm_gc_time_ms": num(metrics.get("JVM GC Time", metrics.get("jvmGcTime"))),
        "shuffle_read_bytes": (
            num(shuffle_read.get("Remote Bytes Read", shuffle_read.get("remoteBytesRead")))
            + num(shuffle_read.get("Local Bytes Read", shuffle_read.get("localBytesRead")))
        ),
        "shuffle_write_bytes": num(shuffle_write.get("Shuffle Bytes Written", shuffle_write.get("bytesWritten"))),
        "shuffle_records_read": num(shuffle_read.get("Total Records Read", shuffle_read.get("recordsRead"))),
        "shuffle_records_written": num(shuffle_write.get("Shuffle Records Written", shuffle_write.get("recordsWritten"))),
        "input_records_read": num(input_metrics.get("Records Read", input_metrics.get("recordsRead"))),
        "output_records_written": num(output_metrics.get("Records Written", output_metrics.get("recordsWritten"))),
        "memory_bytes_spilled": num(metrics.get("Memory Bytes Spilled", metrics.get("memoryBytesSpilled"))),
        "disk_bytes_spilled": num(metrics.get("Disk Bytes Spilled", metrics.get("diskBytesSpilled"))),
        "peak_execution_memory_bytes": num(metrics.get("Peak Execution Memory", metrics.get("peakExecutionMemory"))),
        "input_bytes": num(input_metrics.get("Bytes Read", input_metrics.get("bytesRead"))),
        "output_bytes": num(output_metrics.get("Bytes Written", output_metrics.get("bytesWritten"))),
    }


def extract(args: argparse.Namespace) -> None:
    project = args.project_root.resolve()
    event_dir = (project / args.event_dir).resolve()
    run_file = (project / args.run_file).resolve()
    output_dir = (project / args.output_dir).resolve()

    run_fields, run_rows = read_csv(run_file)
    required = {"dataset", "key", "strategy", "run_type", "run_number", "job_group_id"}
    missing_columns = required - set(run_fields)
    if missing_columns:
        raise ValueError(f"Run CSV missing required columns: {sorted(missing_columns)}")

    benchmark_groups: dict[str, dict[str, str]] = {}
    for row in run_rows:
        gid = (row.get("job_group_id") or "").strip()
        if not gid:
            raise ValueError("A benchmark run row has an empty job_group_id")
        if gid in benchmark_groups:
            raise ValueError(f"Duplicate job_group_id in run CSV: {gid}")
        benchmark_groups[gid] = row

    event_files = discover_event_files(event_dir)
    if not event_files:
        raise FileNotFoundError(f"No non-empty Spark event logs found in {event_dir}")
    inprogress = [p for p in event_files if p.name.endswith(".inprogress")]
    if inprogress and not args.allow_inprogress:
        names = ", ".join(str(p.relative_to(project)) for p in inprogress)
        raise RuntimeError(
            "Spark event log still has an .inprogress suffix. Confirm the benchmark "
            "application has stopped, then rerun. Files: " + names
        )

    # Spark job -> job group; job -> stage ids; stage -> candidate jobs.
    job_to_group: dict[int, str] = {}
    job_start: dict[int, float] = {}
    job_end: dict[int, float] = {}
    job_to_stages: dict[int, set[int]] = defaultdict(set)
    stage_to_jobs: dict[int, set[int]] = defaultdict(set)
    job_start_events = job_end_events = task_end_events = 0
    app_start_events = app_end_events = 0
    event_lines = invalid_json = 0
    successful_events = 0
    task_candidates: dict[tuple[int, int, str], dict[str, Any]] = {}
    duplicate_attempts_removed = 0

    for event_file in event_files:
        with open_event_file(event_file) as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                event_lines += 1
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    invalid_json += 1
                    continue

                etype = event.get("Event", event.get("event", ""))
                if etype == "SparkListenerApplicationStart":
                    app_start_events += 1
                elif etype == "SparkListenerApplicationEnd":
                    app_end_events += 1
                elif etype == "SparkListenerJobStart":
                    job_start_events += 1
                    job_id = int_value(event.get("Job ID", event.get("jobId")), -1)
                    gid = property_group(event)
                    timestamp = num(event.get("Time", event.get("time")))
                    if job_id >= 0 and gid:
                        job_to_group[job_id] = gid
                        job_start[job_id] = timestamp
                    stage_ids = event.get("Stage IDs", event.get("stageIds", [])) or []
                    for sid in stage_ids:
                        sid = int_value(sid, -1)
                        if sid >= 0 and job_id >= 0:
                            job_to_stages[job_id].add(sid)
                            stage_to_jobs[sid].add(job_id)
                elif etype == "SparkListenerJobEnd":
                    job_end_events += 1
                    job_id = int_value(event.get("Job ID", event.get("jobId")), -1)
                    timestamp = num(event.get("Completion Time", event.get("completionTime")))
                    if job_id >= 0:
                        job_end[job_id] = timestamp
                elif etype == "SparkListenerTaskEnd":
                    task_end_events += 1
                    task = parse_task(event)
                    if task is None:
                        continue
                    successful_events += 1
                    key = (task["stage_id"], task["stage_attempt"], task["partition_index"])
                    old = task_candidates.get(key)
                    # Keep the last successful attempt for a stage partition.
                    if old is None:
                        task_candidates[key] = task
                    else:
                        duplicate_attempts_removed += 1
                        old_order = (old["task_attempt"], old["finish_time"], old["task_id"])
                        new_order = (task["task_attempt"], task["finish_time"], task["task_id"])
                        if new_order > old_order:
                            task_candidates[key] = task

    if not job_start_events:
        raise RuntimeError("No SparkListenerJobStart events found; is this the correct event log directory?")
    if not task_end_events:
        raise RuntimeError("No SparkListenerTaskEnd events found in the event log.")

    # Keep the highest successful stage attempt per (stage, partition). Spark
    # stage retries can otherwise double-count work in task totals.
    latest_stage_attempt: dict[tuple[int, str], int] = {}
    for task in task_candidates.values():
        key = (task["stage_id"], task["partition_index"])
        latest_stage_attempt[key] = max(
            latest_stage_attempt.get(key, -1), task["stage_attempt"]
        )

    deduped_tasks = []
    for task in task_candidates.values():
        key = (task["stage_id"], task["partition_index"])
        if task["stage_attempt"] == latest_stage_attempt[key]:
            deduped_tasks.append(task)

    # Determine task ownership. Normally each stage belongs to one job group.
    # If Spark reused a stage across groups, use job start/end time windows.
    tasks_by_group: dict[str, list[dict[str, Any]]] = defaultdict(list)
    unmapped = ambiguous = 0
    for task in deduped_tasks:
        candidate_jobs = stage_to_jobs.get(task["stage_id"], set())
        candidate_groups = {job_to_group[j] for j in candidate_jobs if j in job_to_group}
        if len(candidate_groups) == 1:
            gid = next(iter(candidate_groups))
        elif len(candidate_groups) == 0:
            unmapped += 1
            continue
        else:
            finish = task["finish_time"]
            matching_groups = set()
            for job_id in candidate_jobs:
                gid_candidate = job_to_group.get(job_id)
                if not gid_candidate:
                    continue
                start = job_start.get(job_id, 0.0)
                end = job_end.get(job_id, float("inf"))
                if start <= finish <= (end if end else float("inf")):
                    matching_groups.add(gid_candidate)
            if len(matching_groups) == 1:
                gid = next(iter(matching_groups))
            else:
                ambiguous += 1
                continue
        if gid in benchmark_groups:
            tasks_by_group[gid].append(task)
        # Unrelated job groups are intentionally ignored.

    output_rows = []
    for gid, run in benchmark_groups.items():
        tasks = tasks_by_group.get(gid, [])
        stage_ids = sorted({t["stage_id"] for t in tasks})
        stage_durations: dict[int, list[float]] = defaultdict(list)
        for task in tasks:
            stage_durations[task["stage_id"]].append(task["duration_ms"])
        ratios = []
        for durations in stage_durations.values():
            median = statistics.median(durations) if durations else 0.0
            if median > 0:
                ratios.append(max(durations) / median)

        def total(field: str) -> float:
            return sum(t[field] for t in tasks)

        durations = [t["duration_ms"] for t in tasks]
        output_rows.append({
            "dataset": run["dataset"], "key": run["key"],
            "strategy": run["strategy"], "run_type": run["run_type"],
            "run_number": run["run_number"], "job_group_id": gid,
            "job_count": sum(1 for j, g in job_to_group.items() if g == gid),
            "stage_count": len(stage_ids),
            "successful_task_count": len(tasks),
            "task_attempts_seen": len(tasks),
            "median_task_duration_ms": statistics.median(durations) if durations else 0.0,
            "q1_task_duration_ms": quantile(durations, 0.25),
            "q3_task_duration_ms": quantile(durations, 0.75),
            "max_task_duration_ms": max(durations, default=0.0),
            "max_stage_max_median_ratio": max(ratios, default=0.0),
            "executor_run_time_ms": total("executor_run_time_ms"),
            "executor_cpu_time_ns": total("executor_cpu_time_ns"),
            "jvm_gc_time_ms": total("jvm_gc_time_ms"),
            "shuffle_read_bytes": total("shuffle_read_bytes"),
            "shuffle_write_bytes": total("shuffle_write_bytes"),
            "shuffle_records_read": total("shuffle_records_read"),
            "shuffle_records_written": total("shuffle_records_written"),
            "input_records_read": total("input_records_read"),
            "output_records_written": total("output_records_written"),
            "memory_bytes_spilled": total("memory_bytes_spilled"),
            "disk_bytes_spilled": total("disk_bytes_spilled"),
            "max_peak_execution_memory_bytes": max((t["peak_execution_memory_bytes"] for t in tasks), default=0.0),
            "input_bytes": total("input_bytes"),
            "output_bytes": total("output_bytes"),
            "mapped_stage_count": len(stage_ids),
            "metric_status": "PASS" if tasks else "NO_TASK_METRICS",
        })

    output_dir.mkdir(parents=True, exist_ok=True)
    metrics_path = output_dir / "per_key_group_event_metrics.csv"
    audit_path = output_dir / "event_log_mapping_audit.csv"
    write_csv(metrics_path, output_rows, METRIC_FIELDS)

    group_with_metrics = sum(bool(tasks_by_group.get(gid)) for gid in benchmark_groups)
    audit = {
        "event_log_files": len(event_files),
        "completed_event_log_files": len(event_files) - len(inprogress),
        "inprogress_event_log_files": len(inprogress),
        "event_lines": event_lines,
        "invalid_json_lines": invalid_json,
        "application_start_events": app_start_events,
        "application_end_events": app_end_events,
        "job_start_events": job_start_events,
        "job_end_events": job_end_events,
        "task_end_events": task_end_events,
        "successful_task_events": successful_events,
        "unique_successful_tasks": len(deduped_tasks),
        "benchmark_job_groups": len(benchmark_groups),
        "job_groups_with_metrics": group_with_metrics,
        "job_groups_without_metrics": len(benchmark_groups) - group_with_metrics,
        "unmapped_successful_tasks": unmapped,
        "ambiguous_successful_tasks": ambiguous,
        "duplicate_successful_task_attempts_removed": duplicate_attempts_removed,
        "stage_count": len({t["stage_id"] for t in deduped_tasks}),
        "job_count": len(job_to_group),
    }
    write_csv(audit_path, [audit], AUDIT_FIELDS)

    print("\n========== SPARK EVENT EXTRACTION ==========")
    for key in AUDIT_FIELDS:
        print(f"{key}: {audit[key]}")
    print("Saved:", metrics_path)
    print("Saved:", audit_path)
    print("\nExtraction finished. Run validate_event_metrics.py next.")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", type=Path, required=True)
    parser.add_argument("--event-dir", default="logs/spark-events-local/per_key_group_v1")
    parser.add_argument("--run-file", default="results/per_key_group_benchmark_v1/per_key_group_runs.csv")
    parser.add_argument("--output-dir", default="results/per_key_group_benchmark_v1/event_extraction_v1")
    parser.add_argument("--allow-inprogress", action="store_true")
    args = parser.parse_args()
    try:
        extract(args)
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
