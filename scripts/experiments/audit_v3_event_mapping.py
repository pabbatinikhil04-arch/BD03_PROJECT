import csv
import json
from collections import defaultdict
from pathlib import Path

ROOT = Path.cwd()
EVENT_DIR = ROOT / "logs/spark-events-local/full_matrix_v3"
OUT_DIR = ROOT / "results/controlled_benchmark/full_matrix_v3"

event_files = sorted(
    p for p in EVENT_DIR.iterdir()
    if p.is_file() and not p.name.endswith(".inprogress")
)

if not event_files:
    raise SystemExit("No completed event log found.")

stage_groups = defaultdict(set)
stage_names = {}
unmapped = defaultdict(lambda: {
    "stage_name": "",
    "task_count": 0,
    "duration_ms": [],
    "shuffle_read_bytes": 0,
    "shuffle_write_bytes": 0,
    "memory_spilled": 0,
    "disk_spilled": 0,
})

job_group_counts = defaultdict(int)
task_events = 0
successful = 0
failed = 0

def num(obj, key):
    return int((obj or {}).get(key, 0) or 0)

# Pass 1: stage -> job-group association and stage names.
for path in event_files:
    with path.open(encoding="utf-8", errors="replace") as f:
        for line in f:
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue

            if e.get("Event") == "SparkListenerStageSubmitted":
                info = e.get("Stage Info") or {}
                sid = info.get("Stage ID")
                if sid is not None:
                    stage_names[int(sid)] = info.get("Stage Name", "")

            elif e.get("Event") == "SparkListenerJobStart":
                props = e.get("Properties") or {}
                group = props.get("spark.jobGroup.id")
                if not group:
                    continue

                job_group_counts[group] += 1
                ids = e.get("Stage IDs") or [
                    x.get("Stage ID")
                    for x in e.get("Stage Infos", [])
                    if x.get("Stage ID") is not None
                ]

                for sid in ids:
                    stage_groups[int(sid)].add(group)

# Pass 2: task-end audit, retaining only truly unmapped successful tasks.
for path in event_files:
    with path.open(encoding="utf-8", errors="replace") as f:
        for line in f:
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue

            if e.get("Event") != "SparkListenerTaskEnd":
                continue

            task_events += 1
            reason = e.get("Task End Reason") or {}
            reason = (
                reason.get("Reason", "")
                if isinstance(reason, dict)
                else str(reason)
            )

            if reason != "Success":
                failed += 1
                continue

            successful += 1
            sid = int(e.get("Stage ID", -1))

            if len(stage_groups.get(sid, set())) == 1:
                continue

            info = e.get("Task Info") or {}
            metrics = e.get("Task Metrics") or {}
            read = metrics.get("Shuffle Read Metrics") or {}
            write = metrics.get("Shuffle Write Metrics") or {}

            launch = num(info, "Launch Time")
            finish = num(info, "Finish Time")

            entry = unmapped[sid]
            entry["stage_name"] = stage_names.get(sid, "<stage name unavailable>")
            entry["task_count"] += 1

            if finish >= launch and launch > 0:
                entry["duration_ms"].append(finish - launch)

            entry["shuffle_read_bytes"] += (
                num(read, "Remote Bytes Read")
                + num(read, "Local Bytes Read")
            )
            entry["shuffle_write_bytes"] += num(write, "Bytes Written")
            entry["memory_spilled"] += num(metrics, "Memory Bytes Spilled")
            entry["disk_spilled"] += num(metrics, "Disk Bytes Spilled")

out_path = OUT_DIR / "unmapped_task_stage_audit.csv"

with out_path.open("w", newline="", encoding="utf-8") as f:
    fields = [
        "stage_id", "stage_name", "unmapped_successful_tasks",
        "median_duration_ms", "max_duration_ms",
        "shuffle_read_bytes", "shuffle_write_bytes",
        "memory_bytes_spilled", "disk_bytes_spilled",
        "associated_job_groups",
    ]
    writer = csv.DictWriter(f, fieldnames=fields)
    writer.writeheader()

    for sid, x in sorted(unmapped.items()):
        durations = sorted(x["duration_ms"])
        median = (
            durations[len(durations) // 2]
            if durations else 0
        )
        groups = sorted(stage_groups.get(sid, set()))

        writer.writerow({
            "stage_id": sid,
            "stage_name": x["stage_name"],
            "unmapped_successful_tasks": x["task_count"],
            "median_duration_ms": median,
            "max_duration_ms": max(durations, default=0),
            "shuffle_read_bytes": x["shuffle_read_bytes"],
            "shuffle_write_bytes": x["shuffle_write_bytes"],
            "memory_bytes_spilled": x["memory_spilled"],
            "disk_bytes_spilled": x["disk_spilled"],
            "associated_job_groups": ";".join(groups),
        })

print("========== UNMAPPED TASK AUDIT ==========")
print("Task-end events:", task_events)
print("Successful tasks:", successful)
print("Failed task attempts:", failed)
print("Unmapped successful tasks:", sum(
    x["task_count"] for x in unmapped.values()
))
print("Distinct unmapped stage IDs:", len(unmapped))

for sid, x in sorted(unmapped.items()):
    print(
        f"Stage {sid} | {x['stage_name']} | "
        f"tasks={x['task_count']} | "
        f"associated groups={sorted(stage_groups.get(sid, set()))}"
    )

print("\nSaved:", out_path)

# Plan-file inventory.
plan_dir = OUT_DIR / "physical_plans"
all_txt = sorted(plan_dir.glob("*.txt"))
primary = [
    p for p in all_txt
    if not p.stem.endswith("_query_execution")
]

print("\n========== PHYSICAL PLAN FILE INVENTORY ==========")
print("All .txt files:", len(all_txt))
print("Primary strategy plans:", len(primary))
print("Additional query-execution files:", len(all_txt) - len(primary))

print("\n========== JOB GROUP COUNTS ==========")
print("Unique job groups:", len(job_group_counts))
print("Total job-start events with group IDs:", sum(job_group_counts.values()))
