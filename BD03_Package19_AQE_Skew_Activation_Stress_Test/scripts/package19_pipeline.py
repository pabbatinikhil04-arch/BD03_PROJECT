#!/usr/bin/env python3
"""Run a controlled two-sided heavy-key join and inspect AQE skew splitting."""
from __future__ import annotations

import argparse
import csv
import json
import statistics
import time
from pathlib import Path

from package19_core import (
    expected_join_counts, median, output_signature, plan_features,
    quartiles, strategies, summarize_partition_loads,
)

HOT_KEY = 0
LIGHT_KEY_COUNT = 127
HOT_LEFT_ROWS = 12_000
HOT_RIGHT_ROWS = 40
LIGHT_LEFT_PER_KEY = 200
LIGHT_RIGHT_PER_KEY = 10
PARTITIONS = 36


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def configure(spark, spec: dict, partitions: int) -> None:
    conf = spark.conf
    conf.set("spark.sql.shuffle.partitions", str(partitions))
    conf.set("spark.sql.join.preferSortMergeJoin", "true")
    conf.set("spark.sql.autoBroadcastJoinThreshold", str(spec["broadcast_threshold"]))
    conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", str(spec["broadcast_threshold"]))
    conf.set("spark.sql.adaptive.enabled", str(spec["adaptive"]).lower())
    conf.set("spark.sql.adaptive.skewJoin.enabled", str(spec["skew"]).lower())
    conf.set("spark.sql.adaptive.coalescePartitions.enabled", str(spec["coalesce"]).lower())
    conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", spec["skew_threshold"])
    conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", str(spec["skew_factor"]))
    conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", spec["advisory_partition_size"])


def partition_counts(df, partitions: int) -> list[int]:
    shuffled = df.repartition(partitions, "movie_id")
    return shuffled.rdd.mapPartitions(lambda it: [sum(1 for _ in it)]).collect()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-root", type=Path, default=Path.cwd())
    parser.add_argument("--partitions", type=int, default=PARTITIONS)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--repetitions", type=int, default=5)
    args = parser.parse_args()
    root = args.project_root.resolve()
    if args.partitions < 4 or args.warmups < 0 or args.repetitions < 1:
        raise ValueError("partitions must be >=4, warmups >=0, repetitions >=1")

    from pyspark.sql import SparkSession, functions as F
    from pyspark.storagelevel import StorageLevel

    spark = (SparkSession.builder
             .appName("BD03_Package19_AQE_Skew_Activation_Stress_Test")
             .config("spark.sql.shuffle.partitions", str(args.partitions))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    stamp = time.strftime("run_%Y%m%d_%H%M%S", time.gmtime())
    out = root / "results/aqe_skew_activation_v1" / stamp
    out.mkdir(parents=True, exist_ok=False)

    try:
        light_ids = list(range(1, LIGHT_KEY_COUNT + 1))
        left_hot = (spark.range(HOT_LEFT_ROWS)
                    .select(F.lit(HOT_KEY).cast("long").alias("movie_id"),
                            F.col("id").alias("left_row_id")))
        left_light = (spark.range(LIGHT_KEY_COUNT * LIGHT_LEFT_PER_KEY)
                      .select(((F.col("id") % LIGHT_KEY_COUNT) + 1).cast("long").alias("movie_id"),
                              F.col("id").alias("left_row_id")))
        right_hot = (spark.range(HOT_RIGHT_ROWS)
                     .select(F.lit(HOT_KEY).cast("long").alias("movie_id"),
                             F.col("id").alias("right_row_id")))
        right_light = (spark.range(LIGHT_KEY_COUNT * LIGHT_RIGHT_PER_KEY)
                       .select(((F.col("id") % LIGHT_KEY_COUNT) + 1).cast("long").alias("movie_id"),
                               F.col("id").alias("right_row_id")))
        left = left_hot.unionByName(left_light).persist(StorageLevel.MEMORY_AND_DISK)
        right = right_hot.unionByName(right_light).persist(StorageLevel.MEMORY_AND_DISK)
        left_rows = left.count()
        right_rows = right.count()

        expected_rows = expected_join_counts(
            HOT_KEY, HOT_LEFT_ROWS, HOT_RIGHT_ROWS, light_ids,
            LIGHT_LEFT_PER_KEY, LIGHT_RIGHT_PER_KEY,
        )
        expected_sig = output_signature(expected_rows)
        expected_total_pairs = sum(v for _, v in expected_rows)

        # Measure how the join key distribution maps into the configured shuffle partitions.
        left_loads = partition_counts(left, args.partitions)
        right_loads = partition_counts(right, args.partitions)
        distribution_rows = []
        for side, loads in (("LEFT", left_loads), ("RIGHT", right_loads)):
            distribution_rows.append({"side": side, **summarize_partition_loads(loads)})

        left_frequency = HOT_LEFT_ROWS
        right_frequency = HOT_RIGHT_ROWS
        hot_row = {
            "movie_id": HOT_KEY, "left_frequency": left_frequency,
            "right_frequency": right_frequency,
            "left_max_light_key_frequency": LIGHT_LEFT_PER_KEY,
            "right_max_light_key_frequency": LIGHT_RIGHT_PER_KEY,
            "left_hot_to_light_ratio": left_frequency / LIGHT_LEFT_PER_KEY,
            "right_hot_to_light_ratio": right_frequency / LIGHT_RIGHT_PER_KEY,
            "hot_key_present_on_both_sides": True,
        }

        timing_rows = []
        correctness_rows = []
        summary_rows = []
        plan_rows = []
        all_pass = True
        for spec in strategies():
            durations = []
            final_plan = ""
            final_features = {}
            for run_index in range(args.warmups + args.repetitions):
                configure(spark, spec, args.partitions)
                left_input = left.repartition(args.partitions, "movie_id")
                right_input = right.repartition(args.partitions, "movie_id")
                query = left_input.join(right_input, on="movie_id", how="inner").groupBy("movie_id").count()
                started = time.perf_counter()
                actual = sorted((int(r["movie_id"]), int(r["count"])) for r in query.collect())
                elapsed = time.perf_counter() - started
                actual_sig = output_signature(actual)
                passed = actual == expected_rows and actual_sig == expected_sig
                all_pass = all_pass and passed
                correctness_rows.append({
                    "strategy": spec["name"], "run_index": run_index,
                    "run_type": "WARMUP" if run_index < args.warmups else "MEASURED",
                    "expected_output_signature": expected_sig,
                    "actual_output_signature": actual_sig,
                    "expected_total_join_pairs": expected_total_pairs,
                    "actual_total_join_pairs": sum(v for _, v in actual),
                    "output_keys": len(actual), "status": "PASS" if passed else "FAIL",
                })
                if run_index >= args.warmups:
                    repetition = run_index - args.warmups + 1
                    durations.append(elapsed)
                    timing_rows.append({
                        "strategy": spec["name"], "repetition": repetition,
                        "seconds": round(elapsed, 6), "output_keys": len(actual),
                        "total_join_pairs": sum(v for _, v in actual),
                    })
                final_plan = query._jdf.queryExecution().executedPlan().toString()
                final_features = plan_features(final_plan)

            q1, q3 = quartiles(durations)
            summary_rows.append({
                "strategy": spec["name"], "description": spec["description"],
                "adaptive_enabled": spec["adaptive"], "skew_join_enabled": spec["skew"],
                "coalesce_enabled": spec["coalesce"],
                "broadcast_threshold": spec["broadcast_threshold"],
                "skew_threshold": spec["skew_threshold"], "skew_factor": spec["skew_factor"],
                "advisory_partition_size": spec["advisory_partition_size"],
                "median_seconds": round(median(durations), 6),
                "q1_seconds": round(q1, 6), "q3_seconds": round(q3, 6),
                "iqr_seconds": round(q3 - q1, 6),
                "min_seconds": round(min(durations), 6), "max_seconds": round(max(durations), 6),
                "aqe_skew_reader_activated": final_features["has_skew_reader_marker"],
                **final_features,
            })
            plan_rows.append({"strategy": spec["name"], "final_executed_plan": final_plan})

        baseline = next(x["median_seconds"] for x in summary_rows if x["strategy"] == "STATIC_SORTMERGE")
        for row in summary_rows:
            row["speedup_vs_static_sortmerge"] = round(baseline / row["median_seconds"], 4)

        write_csv(out / "input_partition_distribution.csv", distribution_rows)
        write_csv(out / "hot_key_profile.csv", [hot_row])
        write_csv(out / "run_timings.csv", timing_rows)
        write_csv(out / "strategy_summary.csv", summary_rows)
        write_csv(out / "correctness.csv", correctness_rows)
        write_csv(out / "execution_plans.csv", plan_rows)

        activated = any(x["aqe_skew_reader_activated"] for x in summary_rows if x["strategy"] == "AQE_SKEW_ON")
        summary = {
            "status": "PASS_PACKAGE19_AQE_SKEW_ACTIVATION_STRESS_TEST" if all_pass else "FAIL_PACKAGE19_CORRECTNESS",
            "spark_version": spark.version,
            "workload": "controlled synthetic inner join with one hot movie_id present and frequent on both sides",
            "left_rows": left_rows, "right_rows": right_rows,
            "hot_key": hot_row,
            "light_key_count": LIGHT_KEY_COUNT,
            "expected_output_keys": len(expected_rows),
            "expected_total_join_pairs": expected_total_pairs,
            "partition_count": args.partitions,
            "strategies": [x["name"] for x in strategies()],
            "warmups_per_strategy": args.warmups,
            "measured_repetitions_per_strategy": args.repetitions,
            "timing_rows": len(timing_rows),
            "correctness_rows": len(correctness_rows),
            "correctness_failures": sum(x["status"] != "PASS" for x in correctness_rows),
            "aqe_skew_reader_activated": activated,
            "strategy_summary": summary_rows,
            "limitations": [
                "Synthetic controlled JOB-shaped key workload; not a benchmark on the full JOB database.",
                "Skew thresholds are deliberately low to test AQE activation, not recommended production settings.",
                "Single-node local WSL run; no multi-node scaling result.",
                "This package tests AQE's skew-join response and does not implement the BD-03 selector or Catalyst extension.",
            ],
            "output_directory": str(out),
        }
        (out / "package19_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        report = [
            "BD-03 PACKAGE 19 — AQE SKEW-JOIN ACTIVATION STRESS TEST",
            f"Status: {summary['status']}", f"Spark: {spark.version}",
            f"Input rows: left={left_rows}; right={right_rows}; keys={LIGHT_KEY_COUNT + 1}",
            f"Exact expected join pairs: {expected_total_pairs}",
            f"Correctness: {len(correctness_rows)-summary['correctness_failures']}/{len(correctness_rows)} PASS",
            f"AQE skew reader activated: {activated}",
            "Compare strategy_summary.csv, input_partition_distribution.csv and execution_plans.csv.",
            "A passing correctness result does not imply AQE skew splitting activated; inspect its recorded plan flag.",
        ]
        (out / "package19_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")
        print("========== PACKAGE 19 COMPLETE ==========")
        print(json.dumps(summary, indent=2))
        print(f"Report: {out / 'package19_report.txt'}")
        return 0 if all_pass else 2
    finally:
        try:
            left.unpersist()
            right.unpersist()
        except Exception:
            pass
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
