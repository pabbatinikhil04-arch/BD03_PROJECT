#!/usr/bin/env python3
"""Full-table JOB natural-key aggregation benchmark for Spark 3.5.

Measures default and two-stage heavy-key salted aggregations for:
  movie_info.info_type_id, movie_companies.company_id, movie_keyword.keyword_id.
Source scans/caching and profile/sample construction are outside query timing.
Each strategy receives one warm-up and five measured runs. Correctness is checked
with bidirectional EXCEPT ALL on the grouped outputs.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

from package7_core import detection_scores, holm_adjust, top_key_count, wilcoxon_signed_rank_exact

TABLES = [
    ("movie_info", "info_type_id"),
    ("movie_companies", "company_id"),
    ("movie_keyword", "keyword_id"),
]


def write_csv(path: Path, rows: list[dict], fields: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fields = fields or list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def resolve_column(df, desired: str) -> str:
    by_lower = {c.lower(): c for c in df.columns}
    if desired.lower() not in by_lower:
        raise KeyError(f"Required column '{desired}' not found. Available columns: {df.columns}")
    return by_lower[desired.lower()]


def aggregate_default(base):
    return (base.groupBy("key").agg(F.count(F.lit(1)).cast("long").alias("value")))


def aggregate_salted(base, heavy_keys: list[str], buckets: int):
    if not heavy_keys:
        return aggregate_default(base)
    salted = base.withColumn(
        "salt",
        F.when(F.col("key").isin(heavy_keys), F.pmod(F.col("row_id"), F.lit(buckets)))
         .otherwise(F.lit(0)).cast("int")
    )
    partial = salted.groupBy("key", "salt").agg(F.count(F.lit(1)).cast("long").alias("partial_value"))
    return partial.groupBy("key").agg(F.sum("partial_value").cast("long").alias("value"))


def force_and_fingerprint(result):
    # One action forces the complete aggregate and returns compact result checks.
    row = result.agg(
        F.count(F.lit(1)).cast("long").alias("group_count"),
        F.sum("value").cast("long").alias("sum_value"),
        F.sum(F.xxhash64(F.col("key"), F.col("value"))).cast("long").alias("hash_sum"),
        F.min("value").cast("long").alias("min_group_count"),
        F.max("value").cast("long").alias("max_group_count"),
    ).first()
    return {k: (int(row[k]) if row[k] is not None else 0) for k in row.asDict()}


def median_or_none(values):
    return float(statistics.median(values)) if values else None


def iqr(values):
    if len(values) < 2:
        return 0.0
    ordered = sorted(values)
    q1 = ordered[(len(ordered) - 1) // 4]
    q3 = ordered[(3 * (len(ordered) - 1)) // 4]
    return float(q3 - q1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-root", required=True)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--partitions", type=int, default=36)
    parser.add_argument("--sample-ratio", type=float, default=0.15)
    parser.add_argument("--top-fraction", type=float, default=0.01)
    parser.add_argument("--salt-buckets", type=int, default=8)
    parser.add_argument("--max-heavy-keys", type=int, default=5000)
    parser.add_argument("--measured-runs", type=int, default=5)
    args = parser.parse_args()

    if not 0 < args.sample_ratio <= 1 or not 0 < args.top_fraction <= 1:
        raise ValueError("sample ratio and top fraction must be within (0, 1]")
    if args.partitions < 1 or args.salt_buckets < 2 or args.measured_runs < 2:
        raise ValueError("partitions, salt buckets, or measured runs invalid")

    root = Path(args.project_root).resolve()
    output = Path(args.output_dir).resolve()
    job_root = root / "data" / "dataset" / "job-imdb" / "parquet_named"
    output.mkdir(parents=True, exist_ok=True)

    spark = (SparkSession.builder.appName("BD03_JOB_Natural_Skew_Aggregation_Package7")
             .config("spark.sql.shuffle.partitions", str(args.partitions))
             .config("spark.default.parallelism", str(args.partitions))
             .config("spark.sql.adaptive.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    profile_rows, detection_rows, run_rows, correctness_rows = [], [], [], []
    stats_rows = []
    all_workloads = []
    try:
        print("========== PACKAGE 7: JOB NATURAL-SKEW AGGREGATIONS ==========")
        print("Spark:", spark.version)
        print("JOB root:", job_root)
        print("Partitions:", args.partitions, "Sample ratio:", args.sample_ratio,
              "Top fraction:", args.top_fraction, "Salt buckets:", args.salt_buckets)
        print("Warm-up + measured:", 1, "+", args.measured_runs)

        for table, key_name in TABLES:
            path = job_root / table
            if not path.exists():
                raise FileNotFoundError(f"JOB Parquet directory not found: {path}")
            print(f"\n--- {table}.{key_name} ---")
            raw = spark.read.parquet(str(path))
            actual_key = resolve_column(raw, key_name)
            base = (raw.select(F.col(actual_key).cast("string").alias("key"))
                    .filter(F.col("key").isNotNull())
                    .withColumn("row_id", F.monotonically_increasing_id())
                    .persist(StorageLevel.MEMORY_AND_DISK))
            row_count = int(base.count())
            if row_count <= 0:
                raise RuntimeError(f"No non-null rows for {table}.{key_name}")

            exact_freq = base.groupBy("key").agg(F.count(F.lit(1)).cast("long").alias("freq"))
            exact_stats = exact_freq.agg(
                F.count(F.lit(1)).alias("distinct_keys"),
                F.max("freq").alias("max_frequency"),
                F.expr("percentile_approx(freq, 0.5, 10000)").alias("median_frequency"),
                F.expr("percentile_approx(freq, 0.95, 10000)").alias("p95_frequency"),
            ).first().asDict()
            distinct_keys = int(exact_stats["distinct_keys"])
            oracle_n = top_key_count(distinct_keys, args.top_fraction, args.max_heavy_keys)
            oracle_keys = [str(r["key"]) for r in exact_freq.orderBy(F.desc("freq"), F.asc("key")).limit(oracle_n).collect()]

            sampled_freq = (base.sample(False, args.sample_ratio, seed=20261226)
                            .groupBy("key").agg(F.count(F.lit(1)).cast("long").alias("freq")))
            sampled_distinct = int(sampled_freq.count())
            sampled_n = top_key_count(sampled_distinct, args.top_fraction, args.max_heavy_keys)
            sampled_keys = [str(r["key"]) for r in sampled_freq.orderBy(F.desc("freq"), F.asc("key")).limit(sampled_n).collect()]
            detection = detection_scores(sampled_keys, oracle_keys)
            detection_rows.append({
                "table": table, "key_column": key_name, "sample_ratio": args.sample_ratio,
                "top_fraction": args.top_fraction, "sampled_distinct_keys": sampled_distinct,
                "sampled_heavy_count": len(sampled_keys), "oracle_heavy_count": len(oracle_keys),
                **detection,
            })

            top_rows = exact_freq.orderBy(F.desc("freq"), F.asc("key")).limit(20).collect()
            for rank, r in enumerate(top_rows, start=1):
                profile_rows.append({
                    "table": table, "key_column": key_name, "row_count": row_count,
                    "distinct_keys": distinct_keys,
                    "max_frequency": int(exact_stats["max_frequency"]),
                    "median_frequency": int(exact_stats["median_frequency"]),
                    "p95_frequency": int(exact_stats["p95_frequency"]),
                    "top_key_rank": rank, "top_key": str(r["key"]), "top_key_frequency": int(r["freq"]),
                })

            strategies = [
                ("SPARK_DEFAULT_GROUPBY", []),
                ("SAMPLED_HEAVY_KEY_SALT_8", sampled_keys),
                ("ORACLE_HEAVY_KEY_SALT_8_DIAGNOSTIC", oracle_keys),
            ]
            per_strategy_times: dict[str, list[float]] = {name: [] for name, _ in strategies}

            def execute_one(strategy, heavy, run_type, run_number, execution_order):
                start = time.perf_counter()
                if strategy == "SPARK_DEFAULT_GROUPBY":
                    result = aggregate_default(base)
                else:
                    result = aggregate_salted(base, heavy, args.salt_buckets)
                metrics = force_and_fingerprint(result)
                elapsed = time.perf_counter() - start
                run_rows.append({
                    "table": table, "key_column": key_name, "strategy": strategy,
                    "run_type": run_type, "run_number": run_number,
                    "execution_order": execution_order,
                    "runtime_seconds": round(elapsed, 6),
                    **metrics,
                    "selected_heavy_keys": len(heavy),
                })
                if run_type == "MEASURED":
                    per_strategy_times[strategy].append(elapsed)
                print(f"  {strategy} {run_type} {run_number}: {elapsed:.4f}s, groups={metrics['group_count']}")

            # One warm-up per strategy before measurement.
            for warm_order, (strategy, heavy) in enumerate(strategies, start=1):
                print(f"Warm-up strategy {strategy}; selected heavy keys={len(heavy)}")
                execute_one(strategy, heavy, "WARMUP", 0, warm_order)

            # Rotate execution order each measured round to reduce fixed-order bias.
            for run_number in range(1, args.measured_runs + 1):
                shift = (run_number - 1) % len(strategies)
                ordered = strategies[shift:] + strategies[:shift]
                for execution_order, (strategy, heavy) in enumerate(ordered, start=1):
                    execute_one(strategy, heavy, "MEASURED", run_number, execution_order)

            # Exact output equivalence once per salted strategy and key workload.
            default_result = aggregate_default(base).persist(StorageLevel.MEMORY_AND_DISK)
            default_fp = force_and_fingerprint(default_result)
            for strategy, heavy in strategies[1:]:
                candidate = aggregate_salted(base, heavy, args.salt_buckets).persist(StorageLevel.MEMORY_AND_DISK)
                left_only = int(default_result.exceptAll(candidate).count())
                right_only = int(candidate.exceptAll(default_result).count())
                candidate_fp = force_and_fingerprint(candidate)
                correctness_rows.append({
                    "table": table, "key_column": key_name, "strategy": strategy,
                    "default_groups": default_fp["group_count"],
                    "candidate_groups": candidate_fp["group_count"],
                    "default_sum": default_fp["sum_value"],
                    "candidate_sum": candidate_fp["sum_value"],
                    "left_only_rows": left_only, "right_only_rows": right_only,
                    "mismatched_rows": left_only + right_only,
                    "checksum_match": default_fp["hash_sum"] == candidate_fp["hash_sum"],
                    "correctness": "PASS" if left_only == 0 and right_only == 0 else "FAIL",
                })
                candidate.unpersist()
            default_result.unpersist()

            for strategy, _ in strategies:
                vals = per_strategy_times[strategy]
                all_workloads.append({
                    "table": table, "key_column": key_name, "strategy": strategy,
                    "measured_runs": len(vals), "median_runtime_seconds": median_or_none(vals),
                    "q1_q3_spread_seconds": iqr(vals),
                    "selected_heavy_keys": len([] if strategy == "SPARK_DEFAULT_GROUPBY" else
                        (sampled_keys if strategy == "SAMPLED_HEAVY_KEY_SALT_8" else oracle_keys)),
                })

            # Paired exact Wilcoxon per natural key / alternative strategy.
            baseline = per_strategy_times["SPARK_DEFAULT_GROUPBY"]
            for strategy in ("SAMPLED_HEAVY_KEY_SALT_8", "ORACLE_HEAVY_KEY_SALT_8_DIAGNOSTIC"):
                test = wilcoxon_signed_rank_exact(per_strategy_times[strategy], baseline)
                stats_rows.append({
                    "table": table, "key_column": key_name, "comparison": f"{strategy} vs SPARK_DEFAULT_GROUPBY",
                    **test,
                })
            base.unpersist()
            exact_freq.unpersist() if hasattr(exact_freq, "unpersist") else None

        # Holm correction over the six paired comparisons.
        adjusted = holm_adjust([float(r["p_value"]) for r in stats_rows])
        for row, adj in zip(stats_rows, adjusted):
            row["holm_adjusted_p_value"] = adj
            row["significant_holm_0_05"] = bool(adj < 0.05)

        summary_rows = []
        for table, key_name in TABLES:
            rows = [r for r in all_workloads if r["table"] == table]
            default_median = next(r["median_runtime_seconds"] for r in rows if r["strategy"] == "SPARK_DEFAULT_GROUPBY")
            for r in rows:
                r = dict(r)
                r["runtime_delta_vs_default_percent"] = (
                    100.0 * (r["median_runtime_seconds"] / default_median - 1.0)
                    if default_median else None
                )
                summary_rows.append(r)

        write_csv(output / "job_natural_skew_profile.csv", profile_rows)
        write_csv(output / "heavy_key_detection.csv", detection_rows)
        write_csv(output / "strategy_runs.csv", run_rows)
        write_csv(output / "strategy_summary.csv", summary_rows)
        write_csv(output / "correctness_validation.csv", correctness_rows)
        write_csv(output / "statistical_tests.csv", stats_rows)

        failures = sum(1 for r in correctness_rows if r["correctness"] != "PASS")
        summary = {
            "status": "PASS" if failures == 0 else "CORRECTNESS_FAILURE",
            "spark_version": spark.version,
            "tables": [f"{t}.{k}" for t, k in TABLES],
            "strategies": ["SPARK_DEFAULT_GROUPBY", "SAMPLED_HEAVY_KEY_SALT_8", "ORACLE_HEAVY_KEY_SALT_8_DIAGNOSTIC"],
            "partitions": args.partitions, "sample_ratio": args.sample_ratio,
            "top_fraction": args.top_fraction, "salt_buckets": args.salt_buckets,
            "warmups_per_strategy_per_table": 1,
            "measured_runs_per_strategy_per_table": args.measured_runs,
            "correctness_validation_rows": len(correctness_rows),
            "correctness_failures": failures,
            "statistical_test_rows": len(stats_rows),
            "statistical_method": "Exact two-sided paired Wilcoxon signed-rank; Holm correction across six comparisons",
            "execution_order_policy": "One warm-up per strategy; measured strategy order rotates cyclically by run number",
            "timing_scope": "Aggregation query execution on cached narrow JOB key inputs; source scan and profiling are excluded",
            "scope_note": "JOB natural-key GROUP BY workloads; salting is an aggregation-specific extension, not the original BPAG partitioner or a Catalyst rule.",
            "output_directory": str(output),
            "generated_utc": datetime.now(timezone.utc).isoformat(),
        }
        (output / "package7_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        report = [
            "BD-03 PACKAGE 7 — JOB NATURAL-SKEW AGGREGATION VALIDATION",
            f"Status: {summary['status']}", f"Spark: {spark.version}",
            "Workloads: " + ", ".join(summary["tables"]),
            f"Correctness validations: {len(correctness_rows)}; failures: {failures}",
            "Measured design: one warm-up + five measured runs per strategy and table; measured execution order rotates by run to reduce fixed-order bias.",
            "Statistical tests: exact paired Wilcoxon; Holm adjustment across six tests.",
            "Interpretation caution: timing is local WSL single-node evidence. Do not generalize to multi-node scaling.",
            "Salting is not guaranteed to be faster; interpret runtime, exact equality, and heavy-key detection together.",
        ]
        (output / "package7_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")
        print("\n========== PACKAGE 7 COMPLETE ==========")
        print("Status:", summary["status"])
        print("Correctness validation rows:", len(correctness_rows))
        print("Correctness failures:", failures)
        print("Output:", output)
        if failures:
            raise RuntimeError(f"{failures} correctness validation(s) failed")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
