import csv
import json
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path.cwd()
OUT = ROOT / "results/controlled_benchmark/full_matrix_v3"
EVENT_DIR = ROOT / "logs/spark-events-local/full_matrix_v3"

FEATURE_FILE = OUT / "measured_run_cost_features.csv"

DATASETS = [
    "tpcds-sf1",
    "zipf-0.5",
    "zipf-1.0",
    "zipf-1.5",
    "zipf-2.0",
]

STRATEGIES = [
    "NO_CHANGE_SHUFFLE",
    "AQE_SKEW_JOIN",
    "BROADCAST_JOIN",
    "SALTED_AGG_8",
    "EXACT_FREQ_SPLIT_AGG",
]

def read_csv(path):
    if not path.exists():
        raise FileNotFoundError(path)
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))

def as_float(row, field):
    value = row.get(field, "")
    return float(value) if value not in ("", None) else 0.0

def median(rows, field):
    return round(
        statistics.median(as_float(r, field) for r in rows), 4
    )

def quartiles(rows, field):
    values = [as_float(r, field) for r in rows]
    if len(values) < 2:
        return (values[0], values[0])
    q = statistics.quantiles(values, n=4, method="inclusive")
    return round(q[0], 4), round(q[2], 4)

# -------------------------------------------------------
# PART A: Inspect actual Spark event-log metric field names
# -------------------------------------------------------
event_files = sorted(
    p for p in EVENT_DIR.iterdir()
    if p.is_file() and not p.name.endswith(".inprogress")
)

if not event_files:
    sys.exit("No completed Spark event log found.")

task_end_count = 0
positive_read_byte_count = 0
records_read_field_present = 0
records_read_nonzero = 0
read_key_counts = Counter()
read_examples = []

for event_file in event_files:
    with event_file.open("r", encoding="utf-8", errors="replace") as f:
        for line_number, line in enumerate(f, 1):
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue

            if event.get("Event") != "SparkListenerTaskEnd":
                continue

            reason = event.get("Task End Reason") or {}
            reason = (
                reason.get("Reason", "")
                if isinstance(reason, dict)
                else str(reason)
            )
            if reason != "Success":
                continue

            task_end_count += 1
            metrics = event.get("Task Metrics") or {}
            read = metrics.get("Shuffle Read Metrics") or {}

            for key in read:
                read_key_counts[key] += 1

            read_bytes = (
                int(read.get("Remote Bytes Read", 0) or 0)
                + int(read.get("Local Bytes Read", 0) or 0)
            )

            if read_bytes > 0:
                positive_read_byte_count += 1

                if "Total Records Read" in read:
                    records_read_field_present += 1
                    if int(read.get("Total Records Read", 0) or 0) > 0:
                        records_read_nonzero += 1

                if len(read_examples) < 12:
                    read_examples.append({
                        "event_file": event_file.name,
                        "line_number": line_number,
                        "stage_id": event.get("Stage ID", ""),
                        "shuffle_read_metrics_json": json.dumps(
                            read, sort_keys=True
                        ),
                    })

schema_rows = [{
    "metric_field": key,
    "events_containing_field": count,
} for key, count in sorted(read_key_counts.items())]

schema_path = OUT / "shuffle_read_metric_schema_audit.csv"
with schema_path.open("w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(
        f, fieldnames=["metric_field", "events_containing_field"]
    )
    writer.writeheader()
    writer.writerows(schema_rows)

example_path = OUT / "shuffle_read_metric_examples.csv"
with example_path.open("w", newline="", encoding="utf-8") as f:
    fields = [
        "event_file", "line_number", "stage_id",
        "shuffle_read_metrics_json",
    ]
    writer = csv.DictWriter(f, fieldnames=fields)
    writer.writeheader()
    writer.writerows(read_examples)

print("========== RAW SHUFFLE METRIC AUDIT ==========")
print("Successful task-end events:", task_end_count)
print("Tasks with positive shuffle-read bytes:", positive_read_byte_count)
print("'Records Read' field present on positive-byte tasks:",
      records_read_field_present)
print("'Records Read' nonzero on positive-byte tasks:",
      records_read_nonzero)
print("Actual shuffle-read metric fields:", dict(read_key_counts))
print("Saved:", schema_path)
print("Saved:", example_path)

# -------------------------------------------------------
# PART B: Aggregate 125 measured runs into 25 observations
# -------------------------------------------------------
rows = read_csv(FEATURE_FILE)

if len(rows) != 125:
    sys.exit(f"Expected 125 measured rows; found {len(rows)}.")

groups = defaultdict(list)
for row in rows:
    if row["correctness_mismatches"] != "0":
        sys.exit("Correctness mismatch found; cost profile not generated.")
    groups[(row["dataset"], row["strategy"])].append(row)

expected = {
    (dataset, strategy)
    for dataset in DATASETS
    for strategy in STRATEGIES
}

if set(groups) != expected:
    sys.exit("Dataset/strategy groups are incomplete.")

for key, group in groups.items():
    if len(group) != 5:
        sys.exit(f"{key}: expected 5 runs; found {len(group)}.")

metric_fields = [
    "elapsed_seconds",
    "stage_count",
    "successful_task_count",
    "median_task_duration_ms",
    "max_task_duration_ms",
    "max_stage_max_median_ratio",
    "executor_run_time_ms",
    "executor_cpu_time_ns",
    "jvm_gc_time_ms",
    "shuffle_read_bytes",
    "shuffle_write_bytes",
    "total_shuffle_bytes",
    "memory_bytes_spilled",
    "disk_bytes_spilled",
    "max_peak_execution_memory_bytes",
    "input_bytes",
    "output_bytes",
]

profile = []

for dataset in DATASETS:
    for strategy in STRATEGIES:
        group = groups[(dataset, strategy)]

        elapsed_q1, elapsed_q3 = quartiles(
            group, "elapsed_seconds"
        )

        row = {
            "dataset": dataset,
            "strategy": strategy,
            "measured_runs": len(group),
            "median_elapsed_seconds": median(
                group, "elapsed_seconds"
            ),
            "q1_elapsed_seconds": elapsed_q1,
            "q3_elapsed_seconds": elapsed_q3,
            "correctness_mismatches": 0,
        }

        for field in metric_fields:
            row[f"median_{field}"] = median(group, field)

        # Do not carry strategy_median_seconds into the feature set:
        # it is a summary derived from the measured target.
        profile.append(row)

# Add observed speedups relative to the no-change strategy.
for row in profile:
    baseline = next(
        p["median_elapsed_seconds"]
        for p in profile
        if p["dataset"] == row["dataset"]
        and p["strategy"] == "NO_CHANGE_SHUFFLE"
    )
    row["speedup_vs_no_change"] = round(
        baseline / row["median_elapsed_seconds"], 4
    )
    row["improvement_percent_vs_no_change"] = round(
        (baseline - row["median_elapsed_seconds"])
        / baseline * 100, 2
    )

profile_path = OUT / "observed_cost_profile_v3.csv"
with profile_path.open("w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(
        f, fieldnames=list(profile[0].keys())
    )
    writer.writeheader()
    writer.writerows(profile)

speedup_fields = [
    "dataset", "strategy", "median_elapsed_seconds",
    "speedup_vs_no_change",
    "improvement_percent_vs_no_change",
]

speedup_path = OUT / "strategy_speedup_comparison_v3.csv"
with speedup_path.open("w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=speedup_fields)
    writer.writeheader()
    for row in profile:
        writer.writerow({
            field: row[field] for field in speedup_fields
        })

print("\n========== OBSERVED COST PROFILE ==========")
print("Measured runs:", len(rows))
print("Dataset/strategy profiles:", len(profile))
print("Expected profiles:", len(expected))
print("Saved:", profile_path)
print("Saved:", speedup_path)

print("\n========== STRATEGY WINNERS ==========")
for dataset in DATASETS:
    options = [
        p for p in profile if p["dataset"] == dataset
    ]
    best = min(
        options,
        key=lambda p: p["median_elapsed_seconds"],
    )
    print(
        f"{dataset}: {best['strategy']} | "
        f"{best['median_elapsed_seconds']} s | "
        f"{best['improvement_percent_vs_no_change']}% improvement"
    )

print("\nPASS: observed cost profiles created.")
