import json
import csv
import statistics
from pathlib import Path
from collections import defaultdict

LOGS = {
    "no_change": "app-20261207231833-0011",
    "aqe": "app-20261207231855-0012",
    "salting": "app-20261207231916-0013",
    "broadcast": "app-20261207231957-0014",
    "bpag_style_split": "app-20261207231444-0010",
}

DATASETS = [
    "tpcds-sf1", "zipf-0.5", "zipf-1.0",
    "zipf-1.5", "zipf-2.0"
]

EVENT_DIR = Path("logs/spark-events")
OUTPUT = Path("results/all_strategy_metrics.csv")


def extract(log_path, strategy):
    stage_groups = defaultdict(set)
    stage_info = {}
    tasks = defaultdict(lambda: defaultdict(list))
    failed = defaultdict(int)

    with log_path.open(errors="ignore") as f:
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
                    failed[group] += 1
                    continue

                info = e.get("Task Info", {})
                metrics = e.get("Task Metrics") or {}
                read = metrics.get("Shuffle Read Metrics") or {}
                write = metrics.get("Shuffle Write Metrics") or {}

                duration = (
                    info.get("Finish Time", 0)
                    - info.get("Launch Time", 0)
                )

                tasks[group][sid].append({
                    "duration": duration,
                    "shuffle_read": (
                        read.get("Remote Bytes Read", 0)
                        + read.get("Local Bytes Read", 0)
                    ),
                    "shuffle_write": write.get("Shuffle Bytes Written", 0)
                })

    rows = []

    for dataset in DATASETS:
        group = f"bpag_{dataset}" if strategy == "bpag_style_split" else f"{strategy}_{dataset}"
        stage_tasks = tasks[group]
        all_tasks = [
            task for stage in stage_tasks.values()
            for task in stage
        ]

        stage_ratios = []
        for stage, records in stage_tasks.items():
            durations = [x["duration"] for x in records]
            median = statistics.median(durations) if durations else 0
            if median:
                stage_ratios.append(max(durations) / median)

        stage_ids = [
            sid for sid, groups in stage_groups.items()
            if group in groups
        ]

        stage_durations = []
        for sid in stage_ids:
            info = stage_info.get(sid, {})
            start, end = info.get("start"), info.get("end")
            if start is not None and end is not None:
                stage_durations.append(end - start)

        rows.append({
            "strategy": strategy,
            "dataset": dataset,
            "successful_tasks": len(all_tasks),
            "failed_tasks": failed[group],
            "completed_stages": len(stage_durations),
            "total_shuffle_read_bytes": sum(
                x["shuffle_read"] for x in all_tasks
            ),
            "total_shuffle_write_bytes": sum(
                x["shuffle_write"] for x in all_tasks
            ),
            "max_stage_task_imbalance": round(
                max(stage_ratios), 3
            ) if stage_ratios else 0,
            "sum_stage_duration_ms": sum(stage_durations)
        })

    return rows


all_rows = []

for strategy, filename in LOGS.items():
    path = EVENT_DIR / filename
    if not path.exists():
        raise FileNotFoundError(f"Missing event log: {path}")

    print(f"Extracting {strategy}...")
    all_rows.extend(extract(path, strategy))

OUTPUT.parent.mkdir(parents=True, exist_ok=True)

with OUTPUT.open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=all_rows[0].keys())
    writer.writeheader()
    writer.writerows(all_rows)

print("\nSaved:", OUTPUT)
print("Total rows:", len(all_rows))

for row in all_rows:
    print(
        f"{row['strategy']:16} {row['dataset']:12} "
        f"tasks={row['successful_tasks']:4} "
        f"shuffle_read={row['total_shuffle_read_bytes']:12} "
        f"imbalance={row['max_stage_task_imbalance']}"
    )
