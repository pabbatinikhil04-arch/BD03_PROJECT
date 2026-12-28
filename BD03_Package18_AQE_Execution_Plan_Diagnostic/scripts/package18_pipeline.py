#!/usr/bin/env python3
"""BD-03 Package 18: explain AQE performance via final physical-plan diagnostics."""
from __future__ import annotations

import argparse
import csv
import json
import os
import statistics
import sys
import time
from pathlib import Path

from package18_core import output_signature, median, plan_features, strategy_specs, check_signature

TABLES = ("cast_info", "movie_info", "movie_keyword", "movie_companies")
RIGHT_TABLES = ("movie_info", "movie_keyword", "movie_companies")


def read_cohorts(path: Path) -> dict[str, list[int]]:
    groups: dict[str, list[int]] = {}
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames or not {"cohort", "movie_id"}.issubset(set(reader.fieldnames)):
            raise ValueError(f"{path} must contain cohort and movie_id columns")
        for row in reader:
            cohort = str(row["cohort"]).strip()
            movie_id = int(row["movie_id"])
            groups.setdefault(cohort, [])
            if movie_id not in groups[cohort]:
                groups[cohort].append(movie_id)
    for name, values in groups.items():
        groups[name] = values[:8]
    return groups


def write_csv(path: Path, rows: list[dict], fields: list[str] | None = None) -> None:
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields or list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def set_strategy(spark, spec: dict, partitions: int) -> None:
    conf = spark.conf

    def set_or_default(key: str, value) -> None:
        # Unset restores Spark's own default. The literal string "default" is
        # not a valid value for byte-size / numeric Spark SQL configurations.
        if value == "default":
            try:
                conf.unset(key)
            except Exception:
                # A key may not have been explicitly set in this session yet.
                pass
        else:
            conf.set(key, str(value))

    conf.set("spark.sql.shuffle.partitions", str(partitions))
    conf.set("spark.sql.join.preferSortMergeJoin", "true")
    conf.set("spark.sql.adaptive.enabled", str(spec["adaptive"]).lower())
    conf.set("spark.sql.adaptive.skewJoin.enabled", str(spec["skew"]).lower())
    conf.set("spark.sql.adaptive.coalescePartitions.enabled", str(spec["coalesce"]).lower())
    set_or_default("spark.sql.autoBroadcastJoinThreshold", spec["broadcast_threshold"])
    set_or_default("spark.sql.adaptive.autoBroadcastJoinThreshold", spec["broadcast_threshold"])
    set_or_default("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", spec["skew_threshold"])
    set_or_default("spark.sql.adaptive.skewJoin.skewedPartitionFactor", spec["skew_factor"])
    set_or_default("spark.sql.adaptive.advisoryPartitionSizeInBytes", spec["advisory_partition_size"])


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-root", type=Path, default=Path.cwd())
    parser.add_argument("--profile", type=Path, default=None)
    parser.add_argument("--data-root", type=Path, default=None)
    parser.add_argument("--partitions", type=int, default=36)
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--warmups", type=int, default=1)
    args = parser.parse_args()

    root = args.project_root.resolve()
    profile = (args.profile or root / "results/job_cost_telemetry_v1/run_20261226_050619/cohort_profile.csv").resolve()
    data_root = (args.data_root or root / "data/dataset/job-imdb/parquet_named").resolve()
    if not profile.is_file():
        raise FileNotFoundError(f"Package 14 cohort_profile.csv not found: {profile}")
    for table in TABLES:
        if not (data_root / table).exists():
            raise FileNotFoundError(f"JOB Parquet table directory not found: {data_root / table}")
    if args.partitions < 2 or args.repetitions < 1 or args.warmups < 0:
        raise ValueError("partitions must be >=2, repetitions >=1, warmups >=0")

    cohorts = read_cohorts(profile)
    if not cohorts:
        raise ValueError("No cohorts found in profile")

    from pyspark.sql import SparkSession, functions as F

    spark = (SparkSession.builder.appName("BD03_Package18_AQE_Execution_Plan_Diagnostic")
             .config("spark.sql.shuffle.partitions", str(args.partitions))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    stamp = time.strftime("run_%Y%m%d_%H%M%S", time.gmtime())
    out = root / "results/aqe_execution_plan_diagnostic_v1" / stamp
    out.mkdir(parents=True, exist_ok=False)

    timing_rows: list[dict] = []
    correctness_rows: list[dict] = []
    plan_rows: list[dict] = []
    feature_rows: list[dict] = []
    strategy_rows: list[dict] = []
    workloads = 0
    failed = 0
    try:
        for cohort, movie_ids in sorted(cohorts.items()):
            if not movie_ids:
                continue
            ids = [int(x) for x in movie_ids]
            left = (spark.read.parquet(str(data_root / "cast_info"))
                    .select("movie_id").where(F.col("movie_id").isin(ids)))
            for right_name in RIGHT_TABLES:
                right = (spark.read.parquet(str(data_root / right_name))
                         .select("movie_id").where(F.col("movie_id").isin(ids)))
                workload = f"CAST_INFO_X_{right_name.upper()}__{cohort}"
                workloads += 1
                expected_sig = None
                for spec in strategy_specs():
                    per_run: list[float] = []
                    plan_text = ""
                    signature = ""
                    for run_index in range(args.warmups + args.repetitions):
                        set_strategy(spark, spec, args.partitions)
                        query = left.join(right, on="movie_id", how="inner").groupBy("movie_id").count()
                        start = time.perf_counter()
                        rows = [(int(r["movie_id"]), int(r["count"])) for r in query.collect()]
                        elapsed = time.perf_counter() - start
                        sig = output_signature(rows)
                        signature = sig
                        if expected_sig is None:
                            expected_sig = sig
                        matches = check_signature(expected_sig, sig)
                        correctness_rows.append({
                            "workload": workload, "cohort": cohort, "right_table": right_name,
                            "strategy": spec["name"], "run_index": run_index,
                            "run_type": "WARMUP" if run_index < args.warmups else "MEASURED",
                            "matches_reference": matches, "signature_sha256": sig,
                            "reference_signature_sha256": expected_sig,
                            "status": "PASS" if matches else "FAIL",
                        })
                        if not matches:
                            failed += 1
                        if run_index >= args.warmups:
                            per_run.append(elapsed)
                            timing_rows.append({
                                "workload": workload, "cohort": cohort, "right_table": right_name,
                                "strategy": spec["name"], "repetition": run_index - args.warmups + 1,
                                "seconds": round(elapsed, 6), "output_keys": len(rows),
                                "output_join_count": sum(v for _, v in rows),
                                "signature_sha256": sig,
                            })
                        plan_text = query._jdf.queryExecution().executedPlan().toString()
                    feats = plan_features(plan_text)
                    strategy_rows.append({
                        "workload": workload, "cohort": cohort, "right_table": right_name,
                        "strategy": spec["name"], "description": spec["description"],
                        "adaptive_enabled": spec["adaptive"], "skew_join_enabled": spec["skew"],
                        "coalesce_enabled": spec["coalesce"],
                        "broadcast_threshold": spec["broadcast_threshold"],
                        "skew_threshold": spec["skew_threshold"],
                        "skew_factor": spec["skew_factor"],
                        "advisory_partition_size": spec["advisory_partition_size"],
                        "median_seconds": round(median(per_run), 6),
                        "min_seconds": round(min(per_run), 6), "max_seconds": round(max(per_run), 6),
                        "output_signature_sha256": signature or expected_sig,
                        **feats,
                    })
                    plan_rows.append({"workload": workload, "strategy": spec["name"], "final_executed_plan": plan_text})
                    feature_rows.append({"workload": workload, "strategy": spec["name"], **feats})
                # all runs of all strategies must match the same output signature

        # Comparison table is derived from measured medians.
        by_workload: dict[str, list[dict]] = {}
        for row in strategy_rows:
            by_workload.setdefault(row["workload"], []).append(row)
        for workload, rows in by_workload.items():
            base = next(x["median_seconds"] for x in rows if x["strategy"] == "AQE_DEFAULT")
            best = min(x["median_seconds"] for x in rows)
            for row in rows:
                row["speedup_vs_aqe_default"] = round(base / row["median_seconds"], 4)
                row["is_fastest"] = row["median_seconds"] == best

        write_csv(out / "run_timings.csv", timing_rows)
        write_csv(out / "correctness.csv", correctness_rows)
        write_csv(out / "strategy_summary.csv", strategy_rows)
        write_csv(out / "execution_plans.csv", plan_rows)
        write_csv(out / "plan_features.csv", feature_rows)

        fastest_counts = {}
        for r in strategy_rows:
            if r["is_fastest"]:
                fastest_counts[r["strategy"]] = fastest_counts.get(r["strategy"], 0) + 1
        features_totals = {}
        for key in ("has_broadcast_hash_join", "has_sort_merge_join", "has_coalesced_shuffle_reader", "has_skew_partition_reader"):
            features_totals[key] = sum(bool(r[key]) for r in feature_rows)
        summary = {
            "status": "PASS_PACKAGE18_AQE_PLAN_DIAGNOSTIC" if failed == 0 else "FAIL_PACKAGE18_CORRECTNESS",
            "spark_version": spark.version,
            "cohort_profile": str(profile), "job_parquet_root": str(data_root),
            "cohort_sizes": {k: len(v) for k, v in cohorts.items()},
            "workload_count": workloads, "strategies": [x["name"] for x in strategy_specs()],
            "shuffle_partitions": args.partitions, "warmups_per_strategy": args.warmups,
            "measured_repetitions_per_strategy": args.repetitions,
            "timing_rows": len(timing_rows), "correctness_rows": len(correctness_rows),
            "correctness_fail_rows": failed,
            "fastest_strategy_counts": fastest_counts,
            "final_plan_feature_counts_across_workloads": features_totals,
            "interpretation_limitations": [
                "This is a physical-plan and configuration diagnostic, not a new mitigation selector.",
                "Selected-key JOB pairwise inner joins only; multiway workload results remain separate.",
                "A single-node local WSL Spark run does not establish multi-node behavior.",
                "The skew-sensitive configuration lowers thresholds for diagnosis; it is not a production recommendation.",
                "Plan feature flags are string-based summaries of Spark final executed-plan text."
            ],
            "output_directory": str(out),
        }
        (out / "package18_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        report = [
            "BD-03 PACKAGE 18 — AQE EXECUTION-PLAN DIAGNOSTIC",
            f"Status: {summary['status']}", f"Spark: {spark.version}",
            f"Workloads: {workloads}; strategies: {len(strategy_specs())}",
            f"Measured timing rows: {len(timing_rows)}; correctness: {len(correctness_rows)-failed}/{len(correctness_rows)} PASS",
            "Fastest strategy counts: " + json.dumps(fastest_counts, sort_keys=True),
            "Final-plan feature counts: " + json.dumps(features_totals, sort_keys=True),
            "Use strategy_summary.csv for medians and speedups; execution_plans.csv for the final physical plans.",
            "Do not interpret low-threshold skew-sensitive settings as production settings.",
        ]
        (out / "package18_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")
        print("========== PACKAGE 18 COMPLETE ==========")
        print(json.dumps(summary, indent=2))
        print(f"Report: {out / 'package18_report.txt'}")
        return 0 if failed == 0 else 2
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"PACKAGE18 ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise
