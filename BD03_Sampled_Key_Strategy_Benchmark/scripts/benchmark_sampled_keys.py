#!/usr/bin/env python3
"""Benchmark sampled heavy-key candidates on Spark 3.5.

Primary protocol: 15% sample, fixed seed 42, three Zipf datasets.
Selection uses candidate lists created from sampled estimated_frequency only.
Exact frequencies are used only to verify the candidate's actual input count.
The split strategy uses estimated_frequency to choose its split count; it does
not use exact_frequency for planning.
"""
from __future__ import annotations

import csv
import json
import math
import os
import statistics
import time
from collections import Counter, defaultdict
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = ROOT / "data" / "dataset"
SAMPLE_ROOT = ROOT / "results" / "oracle_sampled_v1" / "sampled_candidate_lists" / "15pct"
ORACLE_FILE = ROOT / "results" / "cost_model_v1" / "oracle_heavy_key_groups_gt1pct.csv"
OUT = ROOT / "results" / "sampled_key_benchmark_v1" / "15pct_seed42"
EVENT_DIR = ROOT / "logs" / "spark-events-local" / "sampled_key_benchmark_v1" / "15pct_seed42"

DATASETS = ("zipf-1.0", "zipf-1.5", "zipf-2.0")
SAMPLE_RATE = 0.15
SAMPLE_SEED = "42"
PARTITIONS = int(os.environ.get("BD03_PARTITIONS", "10"))
SALT_BUCKETS = int(os.environ.get("BD03_SALT_BUCKETS", "8"))
MEASURED_RUNS = 5
STRATEGIES = (
    "NO_CHANGE_SHUFFLE",
    "BROADCAST_JOIN",
    "SALTED_AGG_8",
    "SAMPLED_ESTIMATE_SPLIT_AGG",
)

RUN_COLUMNS = [
    "dataset", "key", "sample_rate", "sample_seed", "sampled_count",
    "estimated_frequency", "estimated_frequency_share",
    "exact_frequency_validation_only", "strategy", "run_type", "run_number",
    "job_group_id", "elapsed_seconds", "result_groups", "joined_rows",
    "max_group_rows", "correctness_mismatches", "validation_status",
    "input_rows", "target_rows", "split_count_used", "partitions", "salt_buckets",
    "timing_scope", "plan_file",
]
VALIDATION_COLUMNS = [
    "dataset", "key", "strategy", "observed_sales_frequency",
    "expected_sales_frequency_validation_only", "reference_groups",
    "candidate_groups", "correctness_mismatches", "validation_status",
]
SUMMARY_COLUMNS = [
    "dataset", "key", "sample_rate", "sample_seed", "sampled_count",
    "estimated_frequency", "exact_frequency_validation_only", "strategy",
    "measured_runs", "median_seconds", "q1_seconds", "q3_seconds",
    "min_seconds", "max_seconds", "all_runs_correct",
]
WINNER_COLUMNS = [
    "dataset", "key", "sample_rate", "sample_seed", "estimated_frequency",
    "exhaustive_best_strategy", "best_median_seconds", "second_best_strategy",
    "second_best_median_seconds", "regret_of_second_best_percent", "correctness_status",
]


def read_csv(path: Path):
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            raise ValueError(f"CSV has no header: {path}")
        return reader.fieldnames, list(reader)


def write_csv(path: Path, rows, columns):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def normalize(rows):
    return Counter((str(r["customer_key"]), int(r["sales_rows"])) for r in rows)


def mismatch_count(expected, actual):
    return sum((expected - actual).values()) + sum((actual - expected).values())


def result_stats(rows):
    vals = [int(r["sales_rows"]) for r in rows]
    return len(rows), sum(vals), max(vals, default=0)


def q1q3(values):
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0], ordered[0]
    q = statistics.quantiles(ordered, n=4, method="inclusive")
    return float(q[0]), float(q[2])


def build_result(strategy, key_sales, customers, estimated_frequency, target_rows):
    if strategy == "BROADCAST_JOIN":
        joined = key_sales.join(F.broadcast(customers), "customer_key", "inner")
        return joined.groupBy("customer_key").agg(F.count(F.lit(1)).alias("sales_rows")), 1

    if strategy == "SALTED_AGG_8":
        joined = key_sales.join(customers, "customer_key", "inner")
        salted = joined.withColumn(
            "_salt", F.pmod(F.monotonically_increasing_id(), F.lit(SALT_BUCKETS))
        )
        partial = salted.groupBy("customer_key", "_salt").agg(
            F.count(F.lit(1)).alias("_partial_count")
        )
        result = partial.groupBy("customer_key").agg(
            F.sum("_partial_count").alias("sales_rows")
        )
        return result, SALT_BUCKETS

    if strategy == "SAMPLED_ESTIMATE_SPLIT_AGG":
        # Crucial leakage control: split count is based on sampled estimate,
        # never on exact_frequency_validation_only.
        split_count = max(1, min(PARTITIONS, math.ceil(estimated_frequency / target_rows)))
        joined = key_sales.join(customers, "customer_key", "inner")
        tagged = joined.withColumn(
            "_salt",
            F.pmod(F.monotonically_increasing_id(), F.lit(split_count)),
        )
        partial = tagged.groupBy("customer_key", "_salt").agg(
            F.count(F.lit(1)).alias("_partial_count")
        )
        result = partial.groupBy("customer_key").agg(
            F.sum("_partial_count").alias("sales_rows")
        )
        return result, split_count

    joined = key_sales.join(customers, "customer_key", "inner")
    return joined.groupBy("customer_key").agg(
        F.count(F.lit(1)).alias("sales_rows")
    ), 1


def load_candidate_files():
    candidates = []
    for dataset in DATASETS:
        path = SAMPLE_ROOT / f"{dataset}_15pct_seed{SAMPLE_SEED}_benchmark_keys.csv"
        if not path.exists():
            raise FileNotFoundError(f"Missing fixed-protocol candidate list: {path}")
        fields, rows = read_csv(path)
        required = {
            "dataset", "key", "exact_frequency", "input_rows", "frequency_share",
            "estimated_frequency", "sampled_count", "sample_rate", "sample_seed",
            "frequency_source", "exact_frequency_role",
        }
        missing = required - set(fields)
        if missing:
            raise ValueError(f"{path.name} missing columns: {sorted(missing)}")
        if not rows:
            raise ValueError(f"Candidate list is empty: {path}")
        for r in rows:
            if r["dataset"].strip() != dataset:
                raise ValueError(f"Dataset mismatch in {path.name}: {r['dataset']}")
            if str(r["sample_seed"]).strip() != SAMPLE_SEED:
                raise ValueError(f"Unexpected sample seed in {path.name}")
            if abs(float(r["sample_rate"]) - SAMPLE_RATE) > 1e-9:
                raise ValueError(f"Unexpected sampling rate in {path.name}")
            if r["frequency_source"] != "sampled_estimate":
                raise ValueError(f"Candidate selection source is not sampled estimate: {path.name}")
            if r["exact_frequency_role"] != "validation_only_not_selection":
                raise ValueError(f"Exact frequency field role is not marked validation-only: {path.name}")
            estimated = float(r["estimated_frequency"])
            if estimated <= 0:
                raise ValueError(f"Invalid sampled estimate for {dataset}/{r['key']}")
            candidates.append({**r, "candidate_file": str(path)})
    return candidates


def oracle_coverage(candidates):
    _, oracle_rows = read_csv(ORACLE_FILE)
    oracle = defaultdict(set)
    for r in oracle_rows:
        d = r["dataset"].strip()
        if d in DATASETS:
            oracle[d].add(str(r["key"]).strip())

    rows = []
    for dataset in DATASETS:
        selected = {str(r["key"]).strip() for r in candidates if r["dataset"] == dataset}
        truth = oracle[dataset]
        tp = len(selected & truth)
        fp = len(selected - truth)
        fn = len(truth - selected)
        p = tp / (tp + fp) if tp + fp else 0.0
        rec = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * p * rec / (p + rec) if p + rec else 0.0
        rows.append({
            "dataset": dataset,
            "sample_rate": SAMPLE_RATE,
            "sample_seed": SAMPLE_SEED,
            "sampled_candidate_count": len(selected),
            "oracle_heavy_key_count": len(truth),
            "true_positives": tp,
            "false_positives": fp,
            "false_negatives": fn,
            "precision": p,
            "recall": rec,
            "f1": f1,
            "selection_basis": "estimated_frequency only; exact frequency validation-only",
        })
    return rows


def main():
    if not ORACLE_FILE.exists():
        raise FileNotFoundError(ORACLE_FILE)
    if OUT.exists() and any(OUT.iterdir()):
        raise RuntimeError(
            f"Output folder already contains files: {OUT}. "
            "Do not overwrite; archive it or choose a new version."
        )
    OUT.mkdir(parents=True, exist_ok=True)
    EVENT_DIR.mkdir(parents=True, exist_ok=True)

    candidates = load_candidate_files()
    coverage_rows = oracle_coverage(candidates)
    write_csv(OUT / "sampled_key_oracle_coverage.csv", coverage_rows, list(coverage_rows[0]))

    by_dataset = defaultdict(list)
    seen = set()
    for r in candidates:
        pair = (r["dataset"], str(r["key"]).strip())
        if pair in seen:
            raise ValueError(f"Duplicate sampled candidate: {pair}")
        seen.add(pair)
        by_dataset[r["dataset"]].append(r)

    event_uri = EVENT_DIR.resolve().as_uri()
    spark = (
        SparkSession.builder
        .appName("BD03_Sampled_Key_Strategy_Benchmark_15pct_seed42")
        .master(os.environ.get("BD03_SPARK_MASTER", "local[4]"))
        .config("spark.sql.shuffle.partitions", str(PARTITIONS))
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", event_uri)
        .config("spark.eventLog.compress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    run_rows, validation_rows, summary_rows, plan_rows = [], [], [], []
    plan_root = OUT / "physical_plans"
    print("========== SAMPLED-KEY STRATEGY BENCHMARK ==========")
    print("Spark:", spark.version)
    print("Sample protocol: 15%, fixed seed 42")
    print("Candidate groups:", len(candidates))
    print("Datasets:", list(DATASETS))
    print("Strategies:", list(STRATEGIES))
    print("Warm-up: 1; measured: 5")

    try:
        group_index = 0
        for dataset in DATASETS:
            sales_path = DATA_ROOT / dataset / "store_sales.parquet"
            customers_path = DATA_ROOT / "tpcds-sf1" / "customer.parquet"
            if not sales_path.exists() or not customers_path.exists():
                raise FileNotFoundError(f"Missing Parquet input for {dataset}")

            print(f"\n========== {dataset} ==========")
            sales = (
                spark.read.parquet(str(sales_path))
                .select(F.col("ss_customer_sk").alias("customer_key"))
                .filter(F.col("customer_key").isNotNull())
                .persist(StorageLevel.MEMORY_AND_DISK)
            )
            customers = (
                spark.read.parquet(str(customers_path))
                .select(F.col("c_customer_sk").alias("customer_key"))
                .filter(F.col("customer_key").isNotNull())
            )
            total_rows = sales.count()
            duplicates = (
                customers.groupBy("customer_key").count()
                .filter(F.col("count") > 1).limit(1).count()
            )
            if duplicates:
                raise RuntimeError("Customer dimension is not unique on customer_key")
            target_rows = max(1, math.ceil(total_rows / PARTITIONS))
            print("Input rows:", total_rows, "sampled candidates:", len(by_dataset[dataset]))

            for candidate_row in by_dataset[dataset]:
                group_index += 1
                key = str(candidate_row["key"]).strip()
                key_int = int(float(key))
                estimated = float(candidate_row["estimated_frequency"])
                exact_validation = int(float(candidate_row["exact_frequency"]))
                sampled_count = int(float(candidate_row["sampled_count"]))

                if int(float(candidate_row["input_rows"])) != total_rows:
                    raise RuntimeError(f"Input row-count mismatch for {dataset}/{key}")

                key_sales = sales.filter(F.col("customer_key") == F.lit(key_int)).persist(
                    StorageLevel.MEMORY_AND_DISK
                )
                cache_gid = f"bd03sample.{dataset}.key{key}.cache"
                spark.sparkContext.setJobGroup(cache_gid, f"Cache sampled key {dataset}/{key}")
                observed = key_sales.count()
                if observed != exact_validation:
                    raise RuntimeError(
                        f"Exact count validation failed for {dataset}/{key}: "
                        f"observed={observed}, recorded_validation={exact_validation}"
                    )

                # Exact count is used only above for input verification. It is not
                # passed into strategy selection or the sampled split planner.
                reference = (
                    key_sales.join(customers, "customer_key", "inner")
                    .groupBy("customer_key")
                    .agg(F.count(F.lit(1)).alias("sales_rows"))
                )
                expected_rows = reference.collect()
                expected = normalize(expected_rows)
                shift = (group_index - 1) % len(STRATEGIES)
                strategy_order = list(STRATEGIES[shift:]) + list(STRATEGIES[:shift])

                print(f"\n[{group_index}/{len(candidates)}] key={dataset}/{key} estimate={estimated:.2f}")
                for strategy in strategy_order:
                    # independent strategy correctness and physical-plan capture
                    gid = f"bd03sample.{dataset}.key{key}.{strategy}.validation"
                    spark.sparkContext.setJobGroup(gid, f"Validate {strategy} {dataset}/{key}")
                    candidate, split_used = build_result(
                        strategy, key_sales, customers, estimated, target_rows
                    )
                    plan_text = candidate._jdf.queryExecution().executedPlan().toString()
                    rel_plan = Path("physical_plans") / dataset / f"key_{key}" / f"{strategy}.txt"
                    absolute_plan = OUT / rel_plan
                    absolute_plan.parent.mkdir(parents=True, exist_ok=True)
                    absolute_plan.write_text(plan_text, encoding="utf-8")
                    actual_rows = candidate.collect()
                    actual = normalize(actual_rows)
                    mismatches = mismatch_count(expected, actual)
                    status = "PASS" if mismatches == 0 else "FAIL"
                    broadcast_hash = "BroadcastHashJoin" in plan_text
                    plan_status = "PASS" if strategy != "BROADCAST_JOIN" or broadcast_hash else "FAIL"
                    validation_rows.append({
                        "dataset": dataset,
                        "key": key,
                        "strategy": strategy,
                        "observed_sales_frequency": observed,
                        "expected_sales_frequency_validation_only": exact_validation,
                        "reference_groups": len(expected),
                        "candidate_groups": len(actual),
                        "correctness_mismatches": mismatches,
                        "validation_status": status,
                    })
                    plan_rows.append({
                        "dataset": dataset,
                        "key": key,
                        "strategy": strategy,
                        "plan_file": str(rel_plan),
                        "broadcast_hash_join": broadcast_hash,
                        "plan_check": plan_status,
                    })
                    if mismatches or plan_status == "FAIL":
                        raise RuntimeError(f"Validation/plan failure: {dataset}/{key}/{strategy}")

                    values = []
                    for run_type, run_number in [("WARMUP", 0)] + [
                        ("MEASURED", i) for i in range(1, MEASURED_RUNS + 1)
                    ]:
                        job_gid = (
                            f"bd03sample.{dataset}.key{key}.{strategy}."
                            f"{run_type.lower()}.{run_number}"
                        )
                        spark.sparkContext.setJobGroup(job_gid, f"{run_type} {strategy} {dataset}/{key}")
                        start = time.perf_counter()
                        run_df, run_split = build_result(
                            strategy, key_sales, customers, estimated, target_rows
                        )
                        output_rows = run_df.collect()
                        elapsed = time.perf_counter() - start
                        run_actual = normalize(output_rows)
                        run_mismatches = mismatch_count(expected, run_actual)
                        if run_mismatches:
                            raise RuntimeError(
                                f"Run correctness failure: {dataset}/{key}/{strategy}/{run_type}/{run_number}"
                            )
                        groups, joined_rows, max_group = result_stats(output_rows)
                        run_rows.append({
                            "dataset": dataset,
                            "key": key,
                            "sample_rate": SAMPLE_RATE,
                            "sample_seed": SAMPLE_SEED,
                            "sampled_count": sampled_count,
                            "estimated_frequency": estimated,
                            "estimated_frequency_share": estimated / total_rows,
                            "exact_frequency_validation_only": exact_validation,
                            "strategy": strategy,
                            "run_type": run_type,
                            "run_number": run_number,
                            "job_group_id": job_gid,
                            "elapsed_seconds": elapsed,
                            "result_groups": groups,
                            "joined_rows": joined_rows,
                            "max_group_rows": max_group,
                            "correctness_mismatches": 0,
                            "validation_status": "PASS",
                            "input_rows": total_rows,
                            "target_rows": target_rows,
                            "split_count_used": run_split,
                            "partitions": PARTITIONS,
                            "salt_buckets": SALT_BUCKETS,
                            "timing_scope": "join_and_aggregation_on_materialized_sampled_key_subset",
                            "plan_file": str(rel_plan),
                        })
                        if run_type == "MEASURED":
                            values.append(elapsed)
                        print(run_type, run_number, "seconds:", round(elapsed, 5))

                    lo, hi = q1q3(values)
                    summary_rows.append({
                        "dataset": dataset,
                        "key": key,
                        "sample_rate": SAMPLE_RATE,
                        "sample_seed": SAMPLE_SEED,
                        "sampled_count": sampled_count,
                        "estimated_frequency": estimated,
                        "exact_frequency_validation_only": exact_validation,
                        "strategy": strategy,
                        "measured_runs": len(values),
                        "median_seconds": statistics.median(values),
                        "q1_seconds": lo,
                        "q3_seconds": hi,
                        "min_seconds": min(values),
                        "max_seconds": max(values),
                        "all_runs_correct": True,
                    })
                key_sales.unpersist(blocking=True)
            sales.unpersist(blocking=True)

        # Write results only after all candidates completed successfully.
        write_csv(OUT / "sampled_key_benchmark_runs.csv", run_rows, RUN_COLUMNS)
        write_csv(OUT / "sampled_key_benchmark_validation.csv", validation_rows, VALIDATION_COLUMNS)
        write_csv(OUT / "sampled_key_benchmark_summary.csv", summary_rows, SUMMARY_COLUMNS)
        write_csv(OUT / "sampled_key_physical_plan_audit.csv", plan_rows,
                  ["dataset", "key", "strategy", "plan_file", "broadcast_hash_join", "plan_check"])

        grouped = defaultdict(list)
        for row in summary_rows:
            grouped[(row["dataset"], row["key"])].append(row)
        winners = []
        for (dataset, key), rows in sorted(grouped.items()):
            if len(rows) != 4:
                raise RuntimeError(f"Incomplete strategy set for {dataset}/{key}")
            ranked = sorted(rows, key=lambda r: r["median_seconds"])
            best, second = ranked[0], ranked[1]
            regret = ((second["median_seconds"] / best["median_seconds"]) - 1.0) * 100.0
            winners.append({
                "dataset": dataset,
                "key": key,
                "sample_rate": SAMPLE_RATE,
                "sample_seed": SAMPLE_SEED,
                "estimated_frequency": best["estimated_frequency"],
                "exhaustive_best_strategy": best["strategy"],
                "best_median_seconds": best["median_seconds"],
                "second_best_strategy": second["strategy"],
                "second_best_median_seconds": second["median_seconds"],
                "regret_of_second_best_percent": regret,
                "correctness_status": "PASS",
            })
        write_csv(OUT / "sampled_key_exhaustive_best.csv", winners, WINNER_COLUMNS)

        manifest = {
            "sample_rate": SAMPLE_RATE,
            "sample_seed": SAMPLE_SEED,
            "datasets": list(DATASETS),
            "candidate_groups": len(candidates),
            "strategy_count": len(STRATEGIES),
            "warmup_runs_per_strategy": 1,
            "measured_runs_per_strategy": MEASURED_RUNS,
            "expected_measured_runs": len(candidates) * len(STRATEGIES) * MEASURED_RUNS,
            "actual_measured_runs": sum(r["run_type"] == "MEASURED" for r in run_rows),
            "actual_total_run_rows": len(run_rows),
            "strategy_validations": len(validation_rows),
            "exhaustive_winner_rows": len(winners),
            "selection_basis": "sampled estimated_frequency only",
            "exact_frequency_role": "post-selection input-count validation only",
            "split_strategy": "sampled estimate sets split count; exact frequency is not used for planning",
            "timing_scope": "join and aggregation on a materialized single-key subset; scan/filter/cache excluded",
            "spark_version": spark.version,
            "partitions": PARTITIONS,
            "salt_buckets": SALT_BUCKETS,
            "status": "PASS",
        }
        (OUT / "sampled_key_benchmark_manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
        )
        report = [
            "BD-03 SAMPLED HEAVY-KEY STRATEGY BENCHMARK",
            f"Protocol: {SAMPLE_RATE:.0%} sample, fixed seed {SAMPLE_SEED}",
            f"Candidate groups: {len(candidates)}",
            f"Measured runs: {manifest['actual_measured_runs']}",
            f"Correctness validation rows: {len(validation_rows)}",
            f"Exhaustive winner rows: {len(winners)}",
            "Selection used sampled estimated_frequency only.",
            "Exact frequencies were used only for post-selection input validation.",
            "Sampled estimate also controls SAMPLED_ESTIMATE_SPLIT_AGG split count.",
            "Timing excludes source scan, key filtering and cache materialization.",
            "This is an isolated-key microbenchmark, not a full multi-key or multiway query.",
            "",
            "ORACLE COVERAGE FOR THIS FIXED SAMPLE",
        ]
        for r in coverage_rows:
            report.append(
                f"{r['dataset']}: candidates={r['sampled_candidate_count']}, "
                f"precision={r['precision']:.4f}, recall={r['recall']:.4f}, F1={r['f1']:.4f}"
            )
        report += ["", "Exhaustive winners by strategy:"]
        count = Counter(r["exhaustive_best_strategy"] for r in winners)
        for strategy in STRATEGIES:
            report.append(f"{strategy}: {count[strategy]}")
        report.append("FINAL STATUS: PASS")
        (OUT / "sampled_key_benchmark_report.txt").write_text(
            "\n".join(report) + "\n", encoding="utf-8"
        )

        print("\n========== SAMPLED BENCHMARK COMPLETE ==========")
        print("Candidate groups:", len(candidates))
        print("Measured runs:", manifest["actual_measured_runs"])
        print("Validation rows:", len(validation_rows))
        print("Exhaustive winners:", len(winners))
        print("Output:", OUT)
        print("PASS: sampled-key benchmark completed and validated.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
