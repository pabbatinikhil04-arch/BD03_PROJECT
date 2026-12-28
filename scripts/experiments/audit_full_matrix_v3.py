from pathlib import Path
import csv
import sys
from collections import Counter, defaultdict

ROOT = Path.cwd()
OUT = ROOT / "results/controlled_benchmark/full_matrix_v3"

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
        raise FileNotFoundError(f"Required file is missing: {path}")
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))

def as_int(value, field):
    try:
        return int(value)
    except (TypeError, ValueError):
        raise ValueError(f"Invalid integer in {field}: {value!r}")

def as_float(value, field):
    try:
        return float(value)
    except (TypeError, ValueError):
        raise ValueError(f"Invalid number in {field}: {value!r}")

runs_path = OUT / "controlled_benchmark_runs.csv"
summary_path = OUT / "controlled_benchmark_summary.csv"
plans_dir = OUT / "physical_plans"

runs = read_csv(runs_path)
summaries = read_csv(summary_path)

errors = []
warnings = []

# 1. Run record validation
if len(runs) != 150:
    errors.append(f"Expected 150 run records; found {len(runs)}.")

run_groups = defaultdict(Counter)
for row in runs:
    key = (row["dataset"], row["strategy"])
    run_groups[key][row["run_type"].upper()] += 1

expected_keys = {
    (dataset, strategy)
    for dataset in DATASETS
    for strategy in STRATEGIES
}

if set(run_groups) != expected_keys:
    missing = sorted(expected_keys - set(run_groups))
    extra = sorted(set(run_groups) - expected_keys)
    if missing:
        errors.append(f"Missing run groups: {missing}")
    if extra:
        errors.append(f"Unexpected run groups: {extra}")

for key in sorted(expected_keys):
    counts = run_groups.get(key, Counter())
    if counts["WARMUP"] != 1 or counts["MEASURED"] != 5:
        errors.append(
            f"{key}: expected 1 warm-up and 5 measured runs; got {dict(counts)}"
        )

for row in runs:
    elapsed = as_float(row["elapsed_seconds"], "elapsed_seconds")
    if elapsed <= 0:
        errors.append(
            f"Non-positive execution time: {row['dataset']} / {row['strategy']}"
        )

# 2. Summary and correctness validation
if len(summaries) != 25:
    errors.append(f"Expected 25 summary rows; found {len(summaries)}.")

summary_map = {}
for row in summaries:
    key = (row["dataset"], row["strategy"])
    if key in summary_map:
        errors.append(f"Duplicate summary row: {key}")
    summary_map[key] = row

if set(summary_map) != expected_keys:
    errors.append("Summary rows do not contain exactly all 25 dataset/strategy combinations.")

for key, row in summary_map.items():
    if as_int(row["measured_runs"], "measured_runs") != 5:
        errors.append(f"{key}: measured_runs is not 5.")
    if as_int(row["correctness_mismatches"], "correctness_mismatches") != 0:
        errors.append(f"{key}: correctness mismatches are not zero.")
    if as_float(row["median_seconds"], "median_seconds") <= 0:
        errors.append(f"{key}: invalid median time.")

# 3. Physical-plan validation
plan_audit = []

for dataset in DATASETS:
    for strategy in STRATEGIES:
        path = plans_dir / f"{dataset}_{strategy}.txt"
        exists = path.exists() and path.stat().st_size > 0
        plan = path.read_text(encoding="utf-8", errors="replace") if exists else ""

        has_smj = "SortMergeJoin" in plan
        has_bhj = "BroadcastHashJoin" in plan
        has_broadcast_exchange = "BroadcastExchange" in plan
        is_adaptive = "AdaptiveSparkPlan" in plan
        is_final = "isFinalPlan=true" in plan
        aqe_shuffle_reads = plan.count("AQEShuffleRead")
        skew_marker = (
            "isskew=true" in plan.lower()
            or "skew=true" in plan.lower()
        )

        if strategy == "NO_CHANGE_SHUFFLE":
            passed = exists and has_smj and not has_bhj
        elif strategy == "BROADCAST_JOIN":
            passed = exists and has_bhj and has_broadcast_exchange
        elif strategy == "AQE_SKEW_JOIN":
            passed = exists and is_adaptive and is_final
            if passed and not skew_marker:
                warnings.append(
                    f"{dataset}: AQE finalized, but no skew-split marker was found."
                )
        else:
            passed = exists

        if not passed:
            errors.append(f"Physical plan validation failed: {dataset} / {strategy}")

        plan_audit.append({
            "dataset": dataset,
            "strategy": strategy,
            "plan_file_exists": exists,
            "sort_merge_join": has_smj,
            "broadcast_hash_join": has_bhj,
            "broadcast_exchange": has_broadcast_exchange,
            "adaptive_plan": is_adaptive,
            "final_adaptive_plan": is_final,
            "aqe_shuffle_reads": aqe_shuffle_reads,
            "skew_split_marker": skew_marker,
            "plan_validation": "PASS" if passed else "FAIL",
        })

# 4. Compare all strategies against no-change baseline
comparison = []
rankings = []

for dataset in DATASETS:
    baseline_key = (dataset, "NO_CHANGE_SHUFFLE")
    baseline = as_float(
        summary_map[baseline_key]["median_seconds"],
        "baseline median_seconds",
    )

    dataset_rows = []

    for strategy in STRATEGIES:
        row = summary_map[(dataset, strategy)]
        median = as_float(row["median_seconds"], "median_seconds")
        speedup = baseline / median
        improvement = (baseline - median) / baseline * 100

        item = {
            "dataset": dataset,
            "strategy": strategy,
            "baseline_median_seconds": round(baseline, 6),
            "strategy_median_seconds": round(median, 6),
            "speedup_vs_no_change": round(speedup, 4),
            "improvement_percent_vs_no_change": round(improvement, 2),
            "correctness_mismatches": as_int(
                row["correctness_mismatches"],
                "correctness_mismatches",
            ),
        }
        comparison.append(item)
        dataset_rows.append(item)

    best = min(dataset_rows, key=lambda x: x["strategy_median_seconds"])
    rankings.append({
        "dataset": dataset,
        "fastest_strategy": best["strategy"],
        "fastest_median_seconds": best["strategy_median_seconds"],
        "speedup_vs_no_change": best["speedup_vs_no_change"],
        "improvement_percent_vs_no_change":
            best["improvement_percent_vs_no_change"],
    })

# 5. Save all audit outputs
def write_csv(path, rows):
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

write_csv(OUT / "benchmark_quality_audit.csv", [{
    "check": "run_records",
    "expected": 150,
    "observed": len(runs),
    "status": "PASS" if len(runs) == 150 else "FAIL",
}, {
    "check": "summary_rows",
    "expected": 25,
    "observed": len(summaries),
    "status": "PASS" if len(summaries) == 25 else "FAIL",
}, {
    "check": "dataset_strategy_groups",
    "expected": 25,
    "observed": len(run_groups),
    "status": "PASS" if set(run_groups) == expected_keys else "FAIL",
}, {
    "check": "zero_correctness_mismatches",
    "expected": 25,
    "observed": sum(
        1 for row in summaries
        if as_int(row["correctness_mismatches"], "correctness_mismatches") == 0
    ),
    "status": "PASS" if not errors else "CHECK",
}])

write_csv(OUT / "physical_plan_audit.csv", plan_audit)
write_csv(OUT / "strategy_comparison_by_dataset.csv", comparison)
write_csv(OUT / "strategy_winners_by_dataset.csv", rankings)

print("\n========== FULL MATRIX V3 AUDIT ==========")
print("Run records:", len(runs))
print("Summary rows:", len(summaries))
print("Dataset/strategy combinations:", len(run_groups))
print("Physical plans:", len(plan_audit))

print("\n========== FASTEST STRATEGY BY DATASET ==========")
for row in rankings:
    print(
        f"{row['dataset']}: {row['fastest_strategy']} | "
        f"median={row['fastest_median_seconds']}s | "
        f"improvement={row['improvement_percent_vs_no_change']}%"
    )

print("\n========== AQE SKEW EVIDENCE ==========")
for row in plan_audit:
    if row["strategy"] == "AQE_SKEW_JOIN":
        print(
            f"{row['dataset']}: final={row['final_adaptive_plan']}, "
            f"AQE shuffle reads={row['aqe_shuffle_reads']}, "
            f"skew marker={row['skew_split_marker']}"
        )

print("\n========== WARNINGS ==========")
for warning in warnings:
    print("WARNING:", warning)

print("\n========== ERRORS ==========")
for error in errors:
    print("ERROR:", error)

if errors:
    sys.exit("\nAUDIT FAILED. Do not proceed to cost-model fitting.")

print("\nAUDIT PASS: full_matrix_v3 is ready for execution-metric analysis.")
print("Outputs saved in:", OUT)
