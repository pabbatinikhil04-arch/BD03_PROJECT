import json
import csv
import statistics
from pathlib import Path
from collections import defaultdict

EVENT_DIR = Path("logs/spark-events")
OUTPUT = Path("results/event_metrics.csv")
OUTPUT.parent.mkdir(parents=True, exist_ok=True)

apps = {}

for file in sorted(EVENT_DIR.iterdir()):
    if not file.is_file() or file.name.startswith("."):
        continue

    app = {
        "app_name": file.name,
        "app_id": file.name,
        "stages": {},
        "tasks": defaultdict(list),
        "failed_tasks": 0
    }

    with file.open(errors="ignore") as f:
        for line in f:
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue

            event = e.get("Event")

            if event == "SparkListenerApplicationStart":
                app["app_name"] = e.get("App Name", file.name)
                app["app_id"] = e.get("App ID", file.name)

            elif event == "SparkListenerStageCompleted":
                s = e.get("Stage Info", {})
                sid = s.get("Stage ID")
                app["stages"][sid] = {
                    "stage_name": s.get("Stage Name", ""),
                    "submission": s.get("Submission Time"),
                    "completion": s.get("Completion Time")
                }

            elif event == "SparkListenerTaskEnd":
                sid = e.get("Stage ID")
                info = e.get("Task Info", {})
                metrics = e.get("Task Metrics") or {}
                reason = e.get("Task End Reason", {})
                reason_name = reason.get("Reason", "") if isinstance(reason, dict) else str(reason)

                if reason_name != "Success":
                    app["failed_tasks"] += 1
                    continue

                shuffle_read = metrics.get("Shuffle Read Metrics") or {}
                shuffle_write = metrics.get("Shuffle Write Metrics") or {}

                app["tasks"][sid].append({
                    "duration": info.get("Finish Time", 0) - info.get("Launch Time", 0),
                    "run_time": metrics.get("Executor Run Time", 0),
                    "shuffle_read": shuffle_read.get("Remote Bytes Read", 0)
                                   + shuffle_read.get("Local Bytes Read", 0),
                    "shuffle_write": shuffle_write.get("Shuffle Bytes Written", 0)
                })

    apps[file.name] = app

rows = []

for filename, app in apps.items():
    all_tasks = [
        task
        for stage_tasks in app["tasks"].values()
        for task in stage_tasks
    ]

    durations = [t["duration"] for t in all_tasks]
    total_read = sum(t["shuffle_read"] for t in all_tasks)
    total_write = sum(t["shuffle_write"] for t in all_tasks)

    median_duration = statistics.median(durations) if durations else 0
    max_duration = max(durations) if durations else 0
    imbalance = max_duration / median_duration if median_duration else 0

    stage_durations = []
    for stage in app["stages"].values():
        start = stage["submission"]
        end = stage["completion"]
        if start is not None and end is not None:
            stage_durations.append(end - start)

    rows.append({
        "event_log": filename,
        "application": app["app_name"],
        "app_id": app["app_id"],
        "successful_tasks": len(all_tasks),
        "failed_tasks": app["failed_tasks"],
        "completed_stages": len(app["stages"]),
        "total_shuffle_read_bytes": total_read,
        "total_shuffle_write_bytes": total_write,
        "max_task_duration_ms": max_duration,
        "median_task_duration_ms": median_duration,
        "max_median_imbalance": round(imbalance, 3),
        "sum_stage_duration_ms": sum(stage_durations)
    })

fields = list(rows[0].keys()) if rows else []

with OUTPUT.open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fields)
    writer.writeheader()
    writer.writerows(rows)

print("Saved:", OUTPUT)
print("Applications processed:", len(rows))

for r in rows:
    print(
        r["event_log"],
        "|", r["application"],
        "| tasks:", r["successful_tasks"],
        "| shuffle read:", r["total_shuffle_read_bytes"],
        "| shuffle write:", r["total_shuffle_write_bytes"],
        "| imbalance:", r["max_median_imbalance"]
    )
