import json
import csv
import statistics
from pathlib import Path
from collections import defaultdict

LOG = Path("logs/spark-events/app-20261207231444-0010")
OUTPUT = Path("results/dataset_cost_metrics.csv")

# Map each Spark stage to its dataset using job-group metadata.
stage_groups = defaultdict(set)
stage_info = {}
tasks = defaultdict(list)
failed_tasks = defaultdict(int)

with LOG.open(errors="ignore") as f:
    for line in f:
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            continue

        event = e.get("Event", "")

        if event == "SparkListenerJobStart":
            props = e.get("Properties") or {}
            group = props.get("spark.jobGroup.id")

            if group:
                for sid in e.get("Stage IDs", []):
                    stage_groups[sid].add(group)

        elif event == "SparkListenerStageCompleted":
            info = e.get("Stage Info", {})
            sid = info.get("Stage ID")
            stage_info[sid] = {
                "start": info.get("Submission Time"),
                "end": info.get("Completion Time")
            }

        elif event == "SparkListenerTaskEnd":
            sid = e.get("Stage ID")
            groups = stage_groups.get(sid, set())

            if len(groups) != 1:
                continue

            group = next(iter(groups))
            reason = e.get("Task End Reason", {})
            reason_name = (
                reason.get("Reason", "")
                if isinstance(reason, dict)
                else str(reason)
            )

            if reason_name != "Success":
                failed_tasks[group] += 1
                continue

            info = e.get("Task Info", {})
            metrics = e.get("Task Metrics") or {}
            read = metrics.get("Shuffle Read Metrics") or {}
            write = metrics.get("Shuffle Write Metrics") or {}

            duration = (
                info.get("Finish Time", 0)
                - info.get("Launch Time", 0)
            )

            tasks[group].append({
                "duration": duration,
                "executor_run_time": metrics.get("Executor Run Time", 0),
                "shuffle_read": (
                    read.get("Remote Bytes Read", 0)
                    + read.get("Local Bytes Read", 0)
                ),
                "shuffle_write": write.get("Shuffle Bytes Written", 0)
            })

# Build one row per dataset.
datasets = [
    "tpcds-sf1",
    "zipf-0.5",
    "zipf-1.0",
    "zipf-1.5",
    "zipf-2.0"
]

rows = []

for dataset in datasets:
    group = f"bpag_{dataset}"
    records = tasks[group]

    durations = [x["duration"] for x in records]
    median = statistics.median(durations) if durations else 0
    maximum = max(durations) if durations else 0

    stage_ids = [
        sid for sid, groups in stage_groups.items()
        if group in groups
    ]

    stage_times = []
    for sid in stage_ids:
        info = stage_info.get(sid, {})
        start = info.get("start")
        end = info.get("end")
        if start is not None and end is not None:
            stage_times.append(end - start)

    rows.append({
        "dataset": dataset,
        "strategy": "bpag_style_split",
        "successful_tasks": len(records),
        "failed_tasks": failed_tasks[group],
        "completed_stages": len(stage_times),
        "total_shuffle_read_bytes": sum(x["shuffle_read"] for x in records),
        "total_shuffle_write_bytes": sum(x["shuffle_write"] for x in records),
        "max_task_duration_ms": maximum,
        "median_task_duration_ms": median,
        "max_median_imbalance": round(maximum / median, 3) if median else 0,
        "sum_stage_duration_ms": sum(stage_times)
    })

OUTPUT.parent.mkdir(parents=True, exist_ok=True)

with OUTPUT.open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)

print("Saved:", OUTPUT)

for row in rows:
    print(
        row["dataset"],
        "| tasks:", row["successful_tasks"],
        "| shuffle read:", row["total_shuffle_read_bytes"],
        "| shuffle write:", row["total_shuffle_write_bytes"],
        "| imbalance:", row["max_median_imbalance"]
    )
