from pathlib import Path
import csv
import sys

ROOT = Path.cwd()
OUT = ROOT / "results/controlled_benchmark/full_matrix_v3"

RUNS_FILE = OUT / "controlled_benchmark_runs.csv"
GROUP_FILE = OUT / "spark_job_group_metrics.csv"
SUMMARY_FILE = OUT / "controlled_benchmark_summary.csv"

OUTPUT_FILE = OUT / "measured_run_cost_features.csv"

def load_csv(path):
    if not path.exists():
        raise FileNotFoundError(path)
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))

def integer(row, key):
    value = row.get(key, "")
    if value in ("", None):
        return 0
    return int(float(value))

def number(row, key):
    value = row.get(key, "")
    if value in ("", None):
        return 0.0
    return float(value)

runs = load_csv(RUNS_FILE)
groups = load_csv(GROUP_FILE)
summaries = load_csv(SUMMARY_FILE)

required_run_fields = {
    "dataset", "strategy", "run_type", "run_number",
    "job_group_id", "elapsed_seconds",
    "result_groups", "joined_rows", "max_group_rows",
}
required_group_fields = {
    "job_group_id", "stage_count", "successful_task_count",
    "median_task_duration_ms", "max_task_duration_ms",
    "max_stage_max_median_ratio",
    "executor_run_time_ms", "executor_cpu_time_ns",
    "jvm_gc_time_ms", "shuffle_read_bytes", "shuffle_write_bytes",
    "memory_bytes_spilled", "disk_bytes_spilled",
    "max_peak_execution_memory_bytes",
    "input_bytes", "output_bytes",
    "shuffle_records_read", "shuffle_records_written",
}
required_summary_fields = {
    "dataset", "strategy", "median_seconds",
    "correctness_mismatches",
}

if runs and not required_run_fields.issubset(runs[0]):
    sys.exit(f"RUN CSV missing fields: {required_run_fields - set(runs[0])}")

if groups and not required_group_fields.issubset(groups[0]):
    sys.exit(
        f"JOB METRICS CSV missing fields: "
        f"{required_group_fields - set(groups[0])}"
    )

if summaries and not required_summary_fields.issubset(summaries[0]):
    sys.exit(
        f"SUMMARY CSV missing fields: "
        f"{required_summary_fields - set(summaries[0])}"
    )

# Keep measured runs only. Warm-ups and validation are excluded.
measured = [
    row for row in runs
    if row["run_type"].strip().upper() == "MEASURED"
]

if len(measured) != 125:
    sys.exit(f"Expected 125 measured runs, found {len(measured)}.")

# Enforce unique job-group IDs in the metrics file.
group_map = {}
for row in groups:
    key = row["job_group_id"]
    if key in group_map:
        sys.exit(f"Duplicate job-group metric row: {key}")
    group_map[key] = row

summary_map = {}
for row in summaries:
    key = (row["dataset"], row["strategy"])
    if key in summary_map:
        sys.exit(f"Duplicate summary row: {key}")
    summary_map[key] = row

output_rows = []
seen_run_groups = set()
missing_metrics = []

for run in measured:
    group_id = run["job_group_id"]

    if not group_id or group_id in seen_run_groups:
        sys.exit(f"Missing or duplicate measured job group: {group_id}")

    seen_run_groups.add(group_id)

    metrics = group_map.get(group_id)
    if metrics is None:
        missing_metrics.append(group_id)
        continue

    key = (run["dataset"], run["strategy"])
    summary = summary_map.get(key)

    if summary is None:
        sys.exit(f"Missing summary row for {key}")

    correctness = integer(summary, "correctness_mismatches")
    if correctness != 0:
        sys.exit(f"Correctness failure in {key}: {correctness}")

    shuffle_read = integer(metrics, "shuffle_read_bytes")
    shuffle_write = integer(metrics, "shuffle_write_bytes")
    input_bytes = integer(metrics, "input_bytes")

    total_shuffle = shuffle_read + shuffle_write

    # This is a descriptive post-execution ratio, not a predictor
    # available before a query runs.
    shuffle_amplification = (
        total_shuffle / input_bytes if input_bytes > 0 else ""
    )

    output_rows.append({
        "dataset": run["dataset"],
        "strategy": run["strategy"],
        "run_number": integer(run, "run_number"),
        "job_group_id": group_id,
        "elapsed_seconds": number(run, "elapsed_seconds"),
        "result_groups": integer(run, "result_groups"),
        "joined_rows": integer(run, "joined_rows"),
        "max_group_rows": integer(run, "max_group_rows"),
        "strategy_median_seconds": number(summary, "median_seconds"),
        "correctness_mismatches": correctness,
        "stage_count": integer(metrics, "stage_count"),
        "successful_task_count": integer(
            metrics, "successful_task_count"
        ),
        "median_task_duration_ms": number(
            metrics, "median_task_duration_ms"
        ),
        "max_task_duration_ms": integer(
            metrics, "max_task_duration_ms"
        ),
        "max_stage_max_median_ratio": number(
            metrics, "max_stage_max_median_ratio"
        ),
        "executor_run_time_ms": integer(
            metrics, "executor_run_time_ms"
        ),
        "executor_cpu_time_ns": integer(
            metrics, "executor_cpu_time_ns"
        ),
        "jvm_gc_time_ms": integer(metrics, "jvm_gc_time_ms"),
        "shuffle_read_bytes": shuffle_read,
        "shuffle_write_bytes": shuffle_write,
        "total_shuffle_bytes": total_shuffle,
        "shuffle_amplification_vs_input": shuffle_amplification,
        "memory_bytes_spilled": integer(
            metrics, "memory_bytes_spilled"
        ),
        "disk_bytes_spilled": integer(
            metrics, "disk_bytes_spilled"
        ),
        "max_peak_execution_memory_bytes": integer(
            metrics, "max_peak_execution_memory_bytes"
        ),
        "input_bytes": input_bytes,
        "output_bytes": integer(metrics, "output_bytes"),
        "shuffle_records_read": integer(
            metrics, "shuffle_records_read"
        ),
        "shuffle_records_written": integer(
            metrics, "shuffle_records_written"
        ),
    })

if missing_metrics:
    sys.exit(
        "Missing job metrics for measured runs: "
        + ", ".join(missing_metrics[:10])
    )

if len(output_rows) != 125:
    sys.exit(f"Expected 125 joined records, got {len(output_rows)}")

fieldnames = list(output_rows[0].keys())

with OUTPUT_FILE.open("w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(output_rows)

print("========== COST-MODEL DATASET CREATED ==========")
print("Measured benchmark runs:", len(measured))
print("Joined job-group metric rows:", len(output_rows))
print("Missing metric matches:", len(missing_metrics))
print("Correctness failures:", sum(
    row["correctness_mismatches"] for row in output_rows
))
print("Output:", OUTPUT_FILE)

print("\n========== DATASET / STRATEGY ROW COUNTS ==========")
counts = {}
for row in output_rows:
    key = (row["dataset"], row["strategy"])
    counts[key] = counts.get(key, 0) + 1

for key in sorted(counts):
    print(f"{key[0]} | {key[1]} | {counts[key]} measured runs")

print("\nPASS: cost-model measurement dataset is ready.")
