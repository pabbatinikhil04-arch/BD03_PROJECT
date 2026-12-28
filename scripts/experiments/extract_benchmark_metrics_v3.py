import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

EVENT_DIR = ROOT / "logs/spark-events-local/full_matrix_v3"
PLAN_DIR = ROOT / "results/controlled_benchmark/full_matrix_v3/physical_plans"
OUT_DIR = ROOT / "results/controlled_benchmark/full_matrix_v3"

STRATEGIES = [
    "NO_CHANGE_SHUFFLE",
    "AQE_SKEW_JOIN",
    "BROADCAST_JOIN",
    "SALTED_AGG_8",
    "EXACT_FREQ_SPLIT_AGG",
]


def read_events(path):
    with path.open("r", encoding="utf-8", errors="replace") as f:
        for line_number, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                print(
                    f"WARNING: Invalid JSON in {path.name}, "
                    f"line {line_number}"
                )


def get_task_reason(event):
    reason = event.get("Task End Reason") or {}
    if isinstance(reason, dict):
        return reason.get("Reason", "")
    return str(reason)


def number(mapping, key):
    value = mapping.get(key, 0)
    return int(value or 0)


def main():
    if not EVENT_DIR.is_dir():
        raise FileNotFoundError(EVENT_DIR)

    event_files = sorted(
        p for p in EVENT_DIR.iterdir()
        if p.is_file() and not p.name.endswith(".inprogress")
    )

    if not event_files:
        raise RuntimeError(
            "No completed Spark event log found. "
            "Check whether the Spark application stopped normally."
        )

    print("Event logs found:", len(event_files))
    for p in event_files:
        print(" ", p.name, p.stat().st_size, "bytes")

    stage_groups = defaultdict(set)
    stage_names = {}
    job_groups = set()

    # Pass 1: associate stage IDs with Spark job groups.
    for path in event_files:
        for event in read_events(path):
            event_type = event.get("Event")

            if event_type == "SparkListenerStageSubmitted":
                info = event.get("Stage Info") or {}
                sid = info.get("Stage ID")
                if sid is not None:
                    stage_names[int(sid)] = info.get("Stage Name", "")

            if event_type != "SparkListenerJobStart":
                continue

            props = event.get("Properties") or {}
            group_id = props.get("spark.jobGroup.id")

            if not group_id:
                continue

            job_groups.add(group_id)

            stage_ids = event.get("Stage IDs")
            if stage_ids is None:
                stage_ids = [
                    s.get("Stage ID")
                    for s in event.get("Stage Infos", [])
                    if s.get("Stage ID") is not None
                ]

            for sid in stage_ids:
                stage_groups[int(sid)].add(group_id)

    print("Job groups found:", len(job_groups))
    print("Stage IDs associated with groups:", len(stage_groups))

    # Pass 2: collect successful task metrics.
    group_tasks = defaultdict(list)
    stage_tasks = defaultdict(list)
    unmapped_tasks = 0
    failed_tasks = 0
    total_task_end_events = 0

    for path in event_files:
        for event in read_events(path):
            if event.get("Event") != "SparkListenerTaskEnd":
                continue

            total_task_end_events += 1

            if get_task_reason(event) != "Success":
                failed_tasks += 1
                continue

            sid = int(event.get("Stage ID", -1))
            task_info = event.get("Task Info") or {}
            metrics = event.get("Task Metrics") or {}

            launch = number(task_info, "Launch Time")
            finish = number(task_info, "Finish Time")
            duration = max(0, finish - launch)

            read = metrics.get("Shuffle Read Metrics") or {}
            write = metrics.get("Shuffle Write Metrics") or {}
            input_metrics = metrics.get("Input Metrics") or {}
            output_metrics = metrics.get("Output Metrics") or {}

            record = {
                "stage_id": sid,
                "task_id": number(task_info, "Task ID"),
                "task_index": number(task_info, "Index"),
                "duration_ms": duration,
                "executor_run_time_ms": number(
                    metrics, "Executor Run Time"
                ),
                "executor_cpu_time_ns": number(
                    metrics, "Executor CPU Time"
                ),
                "jvm_gc_time_ms": number(metrics, "JVM GC Time"),
                "shuffle_read_bytes": (
                    number(read, "Remote Bytes Read")
                    + number(read, "Local Bytes Read")
                ),
                "shuffle_write_bytes": number(
                    write, "Shuffle Bytes Written"
                ),
                "memory_bytes_spilled": number(
                    metrics, "Memory Bytes Spilled"
                ),
                "disk_bytes_spilled": number(
                    metrics, "Disk Bytes Spilled"
                ),
                "peak_execution_memory_bytes": number(
                    metrics, "Peak Execution Memory"
                ),
                "input_bytes": number(input_metrics, "Bytes Read"),
                "output_bytes": number(output_metrics, "Bytes Written"),
                "shuffle_records_read": number(
                    read, "Total Records Read"
                ),
                "shuffle_records_written": number(
                    write, "Shuffle Records Written"
                ),
                "ambiguous_stage_mapping": False,
            }

            groups = sorted(stage_groups.get(sid, []))

            if not groups:
                unmapped_tasks += 1
                continue

            if len(groups) > 1:
                record["ambiguous_stage_mapping"] = True

            for group_id in groups:
                group_tasks[group_id].append(record)
                stage_tasks[(group_id, sid)].append(record)

    # Per-stage metrics and maximum task-duration imbalance.
    stage_rows = []

    for (group_id, sid), tasks in sorted(stage_tasks.items()):
        durations = [
            t["duration_ms"] for t in tasks
            if t["duration_ms"] > 0
        ]

        median_duration = (
            statistics.median(durations) if durations else 0
        )
        max_duration = max(durations, default=0)

        stage_rows.append({
            "job_group_id": group_id,
            "stage_id": sid,
            "stage_name": stage_names.get(sid, ""),
            "task_count": len(tasks),
            "median_task_duration_ms": round(median_duration, 3),
            "max_task_duration_ms": max_duration,
            "max_median_duration_ratio": round(
                max_duration / median_duration, 4
            ) if median_duration else 0,
            "shuffle_read_bytes": sum(
                t["shuffle_read_bytes"] for t in tasks
            ),
            "shuffle_write_bytes": sum(
                t["shuffle_write_bytes"] for t in tasks
            ),
            "memory_bytes_spilled": sum(
                t["memory_bytes_spilled"] for t in tasks
            ),
            "disk_bytes_spilled": sum(
                t["disk_bytes_spilled"] for t in tasks
            ),
        })

    group_rows = []

    for group_id, tasks in sorted(group_tasks.items()):
        durations = [
            t["duration_ms"] for t in tasks
            if t["duration_ms"] > 0
        ]

        group_stage_ratios = [
            row["max_median_duration_ratio"]
            for row in stage_rows
            if row["job_group_id"] == group_id
        ]

        group_rows.append({
            "job_group_id": group_id,
            "stage_count": len({
                t["stage_id"] for t in tasks
            }),
            "successful_task_count": len(tasks),
            "median_task_duration_ms": round(
                statistics.median(durations), 3
            ) if durations else 0,
            "max_task_duration_ms": max(durations, default=0),
            "max_stage_max_median_ratio": max(
                group_stage_ratios, default=0
            ),
            "executor_run_time_ms": sum(
                t["executor_run_time_ms"] for t in tasks
            ),
            "executor_cpu_time_ns": sum(
                t["executor_cpu_time_ns"] for t in tasks
            ),
            "jvm_gc_time_ms": sum(
                t["jvm_gc_time_ms"] for t in tasks
            ),
            "shuffle_read_bytes": sum(
                t["shuffle_read_bytes"] for t in tasks
            ),
            "shuffle_write_bytes": sum(
                t["shuffle_write_bytes"] for t in tasks
            ),
            "memory_bytes_spilled": sum(
                t["memory_bytes_spilled"] for t in tasks
            ),
            "disk_bytes_spilled": sum(
                t["disk_bytes_spilled"] for t in tasks
            ),
            "max_peak_execution_memory_bytes": max(
                (t["peak_execution_memory_bytes"] for t in tasks),
                default=0,
            ),
            "input_bytes": sum(t["input_bytes"] for t in tasks),
            "output_bytes": sum(t["output_bytes"] for t in tasks),
            "shuffle_records_read": sum(
                t["shuffle_records_read"] for t in tasks
            ),
            "shuffle_records_written": sum(
                t["shuffle_records_written"] for t in tasks
            ),
            "ambiguous_stage_mapping": any(
                t["ambiguous_stage_mapping"] for t in tasks
            ),
        })

    def write_csv(path, rows):
        if not rows:
            print("WARNING: No rows to write:", path.name)
            return
        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(
                f, fieldnames=list(rows[0].keys())
            )
            writer.writeheader()
            writer.writerows(rows)

    write_csv(
        OUT_DIR / "spark_stage_metrics.csv",
        stage_rows,
    )
    write_csv(
        OUT_DIR / "spark_job_group_metrics.csv",
        group_rows,
    )

    # Audit saved physical plans.
    plan_rows = []

    for path in sorted(
        p for p in PLAN_DIR.glob("*.txt")
        if not p.stem.endswith("_query_execution")
    ):
        stem = path.stem
        strategy = next(
            (s for s in STRATEGIES if stem.endswith("_" + s)),
            "UNKNOWN",
        )
        dataset = (
            stem[: -(len(strategy) + 1)]
            if strategy != "UNKNOWN" else stem
        )

        text = path.read_text(
            encoding="utf-8", errors="replace"
        )
        lower = text.lower()

        row = {
            "dataset": dataset,
            "strategy": strategy,
            "plan_file": path.name,
            "adaptive_plan": "AdaptiveSparkPlan" in text,
            "adaptive_final_true": "isFinalPlan=true" in text,
            "adaptive_final_false": "isFinalPlan=false" in text,
            "sort_merge_join": "SortMergeJoin" in text,
            "broadcast_hash_join": "BroadcastHashJoin" in text,
            "broadcast_nested_loop_join": "BroadcastNestedLoopJoin" in text,
            "aqe_shuffle_read": "AQEShuffleRead" in text,
            "skew_marker": (
                "isskew=true" in lower
                or "skewed" in lower
            ),
        }
        plan_rows.append(row)

    write_csv(
        OUT_DIR / "physical_plan_audit.csv",
        plan_rows,
    )

    ambiguous = sum(
        1 for r in group_rows
        if r["ambiguous_stage_mapping"]
    )

    print("\n========== EVENT LOG AUDIT ==========")
    print("Task-end events:", total_task_end_events)
    print("Successful tasks assigned:", sum(
        r["successful_task_count"] for r in group_rows
    ))
    print("Failed task attempts:", failed_tasks)
    print("Unmapped successful tasks:", unmapped_tasks)
    print("Groups with ambiguous stage mappings:", ambiguous)

    print("\nSaved:")
    print(OUT_DIR / "spark_stage_metrics.csv")
    print(OUT_DIR / "spark_job_group_metrics.csv")
    print(OUT_DIR / "physical_plan_audit.csv")

    print("\n========== PHYSICAL PLAN SUMMARY ==========")
    for strategy in STRATEGIES:
        rows = [
            r for r in plan_rows
            if r["strategy"] == strategy
        ]
        print(
            strategy,
            "| plans:", len(rows),
            "| broadcast hash:", sum(
                bool(r["broadcast_hash_join"]) for r in rows
            ),
            "| adaptive final:", sum(
                bool(r["adaptive_final_true"]) for r in rows
            ),
            "| AQE shuffle read:", sum(
                bool(r["aqe_shuffle_read"]) for r in rows
            ),
            "| skew markers:", sum(
                bool(r["skew_marker"]) for r in rows
            ),
        )


if __name__ == "__main__":
    main()
