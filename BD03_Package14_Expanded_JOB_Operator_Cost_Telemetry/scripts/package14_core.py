"""Dependency-free Spark event-log metrics extraction for BD-03 Package 14."""
from __future__ import annotations

import json
import math
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Iterable

METRIC_FIELDS = (
    "executor_run_time_ms", "executor_cpu_time_ms", "jvm_gc_time_ms",
    "shuffle_read_bytes", "shuffle_write_bytes", "memory_bytes_spilled",
    "disk_bytes_spilled", "input_bytes", "output_bytes",
)

def clear_job_group(spark_context) -> None:
    """Clear Spark job-group local properties using the supported PySpark API.

    Spark 3.5.x exposes setJobGroup() and setLocalProperty(), but does not
    expose SparkContext.clearJobGroup(). Clear all properties set by
    setJobGroup() so a subsequent action cannot inherit the previous group.
    """
    for key in (
        "spark.jobGroup.id",
        "spark.job.description",
        "spark.job.interruptOnCancel",
    ):
        spark_context.setLocalProperty(key, None)



def _number(value, default=0.0):
    try:
        x = float(value)
        return x if math.isfinite(x) and x >= 0 else default
    except (TypeError, ValueError):
        return default


def _get_group(properties: dict) -> str | None:
    value = properties.get("spark.jobGroup.id") if isinstance(properties, dict) else None
    return str(value) if value not in (None, "") else None


def _is_successful(event: dict, task_info: dict) -> bool:
    if "Successful" in task_info:
        return bool(task_info.get("Successful"))
    reason = event.get("Task End Reason", event.get("Task End Reason Info", {}))
    if isinstance(reason, dict):
        return reason.get("Reason") == "Success"
    return str(reason).lower() == "success"


def _task_metric_values(event: dict) -> dict:
    m = event.get("Task Metrics") or {}
    inp = m.get("Input Metrics") or {}
    out = m.get("Output Metrics") or {}
    sr = m.get("Shuffle Read Metrics") or {}
    sw = m.get("Shuffle Write Metrics") or {}
    return {
        # Spark event log stores executor run time and GC in ms; CPU and shuffle-write time in ns.
        "executor_run_time_ms": _number(m.get("Executor Run Time")),
        "executor_cpu_time_ms": _number(m.get("Executor CPU Time")) / 1_000_000,
        "jvm_gc_time_ms": _number(m.get("JVM GC Time", m.get("Jvm GC Time"))),
        "shuffle_read_bytes": _number(sr.get("Remote Bytes Read")) + _number(sr.get("Local Bytes Read")),
        "shuffle_write_bytes": _number(sw.get("Shuffle Bytes Written")),
        "memory_bytes_spilled": _number(m.get("Memory Bytes Spilled")),
        "disk_bytes_spilled": _number(m.get("Disk Bytes Spilled")),
        "peak_execution_memory_bytes": _number(m.get("Peak Execution Memory")),
        "input_bytes": _number(inp.get("Bytes Read")),
        "output_bytes": _number(out.get("Bytes Written")),
        "shuffle_fetch_wait_time_ms": _number(sr.get("Fetch Wait Time")),
        "shuffle_write_time_ms": _number(sw.get("Shuffle Write Time")) / 1_000_000,
    }


def _load_events(event_dir: Path) -> tuple[list[dict], list[str], int]:
    files = sorted(p for p in event_dir.rglob("*") if p.is_file()
                    and not p.name.endswith(".inprogress")
                    and not p.name.endswith(".crc")
                    and not p.name.startswith("."))
    if not files:
        raise FileNotFoundError(f"No completed Spark event log found under {event_dir}")
    events = []
    malformed = 0
    for path in files:
        # Package 14 disables event-log compression; reject binary/compressed data explicitly.
        with path.open("r", encoding="utf-8", errors="replace") as stream:
            for line in stream:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                    if isinstance(obj, dict):
                        events.append(obj)
                except json.JSONDecodeError:
                    malformed += 1
    return events, [str(p) for p in files], malformed


def extract_event_metrics(event_dir: Path, run_rows: list[dict]) -> tuple[list[dict], list[dict], dict]:
    """Map successful task metrics to unique Spark job-group IDs from Package 14 actions."""
    events, event_files, malformed = _load_events(event_dir)
    group_jobs: dict[str, set] = defaultdict(set)
    stage_groups: dict[int, set] = defaultdict(set)
    task_candidates: dict[tuple, list[dict]] = defaultdict(list)
    for event in events:
        kind = event.get("Event")
        if kind == "SparkListenerJobStart":
            props = event.get("Properties") or {}
            group = _get_group(props)
            if not group:
                continue
            job_id = event.get("Job ID")
            if job_id is not None:
                group_jobs[group].add(str(job_id))
            for stage_id in event.get("Stage IDs") or []:
                try:
                    stage_groups[int(stage_id)].add(group)
                except (TypeError, ValueError):
                    pass
        elif kind == "SparkListenerTaskEnd":
            try:
                stage_id = int(event.get("Stage ID"))
                stage_attempt = int(event.get("Stage Attempt ID", 0))
            except (TypeError, ValueError):
                continue
            groups = stage_groups.get(stage_id, set())
            if len(groups) != 1:
                continue
            info = event.get("Task Info") or {}
            if not _is_successful(event, info):
                continue
            try:
                index = int(info.get("Index", info.get("Partition ID", -1)))
                attempt = int(info.get("Attempt", 0))
            except (TypeError, ValueError):
                continue
            if index < 0:
                continue
            group = next(iter(groups))
            vals = _task_metric_values(event)
            vals.update({
                "stage_id": stage_id, "stage_attempt": stage_attempt,
                "index": index, "attempt": attempt,
                "finish_time": _number(info.get("Finish Time"), float("inf")),
                "task_id": str(info.get("Task ID", "")),
            })
            task_candidates[(group, stage_id, stage_attempt, index)].append(vals)

    selected_tasks: dict[str, list[dict]] = defaultdict(list)
    for (group, _stage, _stage_attempt, _index), candidates in task_candidates.items():
        # Keep one successful attempt per partition; prefer earliest finisher to avoid speculative double counting.
        candidates.sort(key=lambda r: (r["finish_time"], r["attempt"], r["task_id"]))
        selected_tasks[group].append(candidates[0])

    grouped_runs = defaultdict(list)
    for row in run_rows:
        grouped_runs[str(row["job_group_id"])].append(row)

    metrics_rows, audit_rows = [], []
    for group, associated_runs in sorted(grouped_runs.items()):
        jobs = group_jobs.get(group, set())
        tasks = selected_tasks.get(group, [])
        stages = {t["stage_id"] for t in tasks}
        stage_ambiguous = sum(1 for sid, groups in stage_groups.items() if group in groups and len(groups) > 1)
        sums = {field: sum(float(t.get(field, 0.0)) for t in tasks) for field in METRIC_FIELDS}
        peak_mem = max((float(t.get("peak_execution_memory_bytes", 0.0)) for t in tasks), default=0.0)
        task_times = [float(t.get("executor_run_time_ms", 0.0)) for t in tasks if float(t.get("executor_run_time_ms", 0.0)) > 0]
        imbalance = (max(task_times) / statistics.median(task_times)) if task_times else 0.0
        source = associated_runs[0]
        if stage_ambiguous:
            status = "AMBIGUOUS_STAGE_MAPPING"
        elif not jobs:
            status = "MISSING_JOB_GROUP"
        elif not tasks:
            status = "MISSING_SUCCESSFUL_TASKS"
        else:
            status = "PASS"
        row = {
            "job_group_id": group, "workload": source["workload"], "cohort": source["cohort"],
            "strategy": source["strategy"], "run_type": source["run_type"],
            "run_number": source["run_number"], "job_count": len(jobs),
            "stage_count": len(stages), "successful_task_count": len(tasks),
            **{k: round(v, 6) for k, v in sums.items()},
            "peak_execution_memory_max_bytes": int(peak_mem),
            "shuffle_fetch_wait_time_ms": round(sum(float(t.get("shuffle_fetch_wait_time_ms", 0)) for t in tasks), 6),
            "shuffle_write_time_ms": round(sum(float(t.get("shuffle_write_time_ms", 0)) for t in tasks), 6),
            "task_max_to_median_run_time_ratio": round(imbalance, 6),
            "ambiguous_stage_count": stage_ambiguous,
            "mapping_status": status,
        }
        metrics_rows.append(row)
        audit_rows.append({
            "job_group_id": group, "workload": source["workload"], "strategy": source["strategy"],
            "run_type": source["run_type"], "run_number": source["run_number"],
            "mapped_jobs": len(jobs), "mapped_stages": len(stages),
            "successful_tasks": len(tasks), "ambiguous_stages": stage_ambiguous,
            "mapping_status": status,
        })

    meta = {
        "event_files": event_files, "event_count": len(events), "malformed_event_lines": malformed,
        "job_group_count_in_benchmark": len(grouped_runs),
        "job_group_count_mapped_to_jobs": sum(bool(group_jobs.get(g)) for g in grouped_runs),
        "job_group_count_mapped_to_tasks": sum(bool(selected_tasks.get(g)) for g in grouped_runs),
        "ambiguous_stage_count": sum(1 for _sid, groups in stage_groups.items() if len(groups) > 1),
    }
    return metrics_rows, audit_rows, meta


def median_cost_profiles(rows: list[dict]) -> list[dict]:
    fields = list(METRIC_FIELDS) + [
        "peak_execution_memory_max_bytes", "task_max_to_median_run_time_ratio",
        "shuffle_fetch_wait_time_ms", "shuffle_write_time_ms",
    ]
    groups = defaultdict(list)
    for row in rows:
        if row["run_type"] == "MEASURED":
            groups[(row["workload"], row["cohort"], row["strategy"])].append(row)
    result = []
    for (workload, cohort, strategy), values in sorted(groups.items()):
        out = {"workload": workload, "cohort": cohort, "strategy": strategy,
               "measured_action_count": len(values),
               "all_actions_mapped": all(r["mapping_status"] == "PASS" for r in values)}
        for field in fields:
            vals = [float(r.get(field, 0.0)) for r in values]
            out[f"median_{field}"] = statistics.median(vals)
        result.append(out)
    return result


def build_validation(run_rows: list[dict], metrics_rows: list[dict], correctness_rows: list[dict], malformed: int) -> list[dict]:
    expected = len(run_rows)
    statuses = [r["mapping_status"] for r in metrics_rows]
    checks = [
        ("one_event_metric_row_per_benchmark_action", expected, len(metrics_rows), len(metrics_rows) == expected),
        ("unique_job_group_ids", expected, len({r["job_group_id"] for r in metrics_rows}), len({r["job_group_id"] for r in metrics_rows}) == expected),
        ("every_action_has_job_group_and_successful_tasks", expected, sum(s == "PASS" for s in statuses), all(s == "PASS" for s in statuses) and len(statuses) == expected),
        ("all_correctness_rows_pass", 90, sum(r.get("correctness") == "PASS" and int(r.get("mismatched_groups", -1)) == 0 for r in correctness_rows), len(correctness_rows) == 90 and all(r.get("correctness") == "PASS" and int(r.get("mismatched_groups", -1)) == 0 for r in correctness_rows)),
        ("no_malformed_event_lines", 0, malformed, malformed == 0),
    ]
    return [{"check": name, "expected": exp, "actual": actual, "passed": bool(ok)} for name, exp, actual, ok in checks]
