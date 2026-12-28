#!/usr/bin/env python3
"""Compare Spark's default hash partitioning with BPAG-R on real Parquet rows.

This is an ORACLE-key experiment: exact key frequencies are collected from the
full input before building the BPAG-R key -> partition plan. It evaluates
partition balance and routing cost, not sampled end-to-end BPAG-R performance.
"""
from __future__ import annotations

import csv
import math
import os
import statistics
import sys
import time
from pathlib import Path
from typing import Iterable

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2]
DATASET_NAME = os.environ.get("BPAG_DATASET", "zipf-1.0")
PARQUET_PATH = ROOT / "data" / "dataset" / DATASET_NAME / "store_sales.parquet"
KEY_COLUMN = os.environ.get("BPAG_KEY_COLUMN", "ss_customer_sk")
PARTITION_COUNT = int(os.environ.get("BPAG_PARTITIONS", "10"))
HIGH_WEIGHT_FRACTION = 0.20
HWKP_TOLERANCE = 0.92
RANDOM_SEED = 42
WARMUP_RUNS = 1
MEASURED_RUNS = 5
OUTPUT_DIR = ROOT / "results" / "bpag_r"

sys.path.insert(0, str(ROOT))
from src.bpag_r.bpag_r_core import build_partition_plan  # noqa: E402


def percentile(values: list[float], q: float) -> float:
    """Linear-interpolated percentile without requiring NumPy."""
    if not values:
        return float("nan")
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * q
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def partition_loads(rdd, partition_count: int) -> list[int]:
    """Return one record count for every physical RDD partition."""
    indexed = rdd.mapPartitionsWithIndex(
        lambda partition_id, iterator: [(partition_id, sum(1 for _ in iterator))]
    ).collect()
    loads = [0] * partition_count
    for partition_id, count in indexed:
        loads[int(partition_id)] = int(count)
    return loads


def make_bpag_partitioner(broadcast_mapping):
    """Create a deterministic Spark partition function backed by a broadcast."""
    def route(key):
        try:
            return int(broadcast_mapping.value[key])
        except KeyError as exc:
            raise KeyError(f"BPAG-R has no partition mapping for key {key!r}") from exc
    return route


def run_one(base_rdd, strategy: str, partition_count: int, partition_func=None):
    start = time.perf_counter()
    if strategy == "HASH":
        routed = base_rdd.partitionBy(partition_count)
    elif strategy == "BPAG_R_ORACLE":
        routed = base_rdd.partitionBy(partition_count, partition_func)
    else:
        raise ValueError(f"Unknown strategy: {strategy}")

    routed.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        row_count = routed.count()
        loads = partition_loads(routed, partition_count)
        elapsed = time.perf_counter() - start
    finally:
        routed.unpersist(blocking=True)

    if row_count != sum(loads):
        raise AssertionError(
            f"Record accounting mismatch: count={row_count}, partition sum={sum(loads)}"
        )
    if row_count != base_rdd.count():
        raise AssertionError("Partitioning changed the input row count")

    average = sum(loads) / partition_count
    median = statistics.median(loads)
    maximum = max(loads) if loads else 0
    minimum = min(loads) if loads else 0
    metrics = {
        "strategy": strategy,
        "rows": row_count,
        "partitions": partition_count,
        "minimum_partition_rows": minimum,
        "maximum_partition_rows": maximum,
        "average_partition_rows": average,
        "median_partition_rows": median,
        "max_to_average": maximum / average if average else 0.0,
        "max_to_median": maximum / median if median else 0.0,
        "empty_partitions": sum(1 for value in loads if value == 0),
        "partition_seconds": elapsed,
        "partition_loads": ";".join(str(value) for value in loads),
    }
    return metrics, routed


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        raise ValueError(f"No rows to write to {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    if not PARQUET_PATH.exists():
        raise FileNotFoundError(f"Parquet dataset not found: {PARQUET_PATH}")

    spark = (
        SparkSession.builder
        .appName("BD03_Hash_vs_BPAG_R_Oracle_Comparison")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("========== HASH vs BPAG-R ORACLE COMPARISON ==========")
        print(f"Dataset: {DATASET_NAME}")
        print(f"Input: {PARQUET_PATH}")
        print(f"Key column: {KEY_COLUMN}")
        print(f"Partitions: {PARTITION_COUNT}")

        frame = spark.read.parquet(str(PARQUET_PATH))
        if KEY_COLUMN not in frame.columns:
            raise ValueError(
                f"Required key column {KEY_COLUMN!r} is absent. "
                f"Available columns include: {frame.columns[:30]}"
            )

        # Full exact aggregation is deliberately used to isolate routing quality.
        exact_rows = (
            frame.select(F.col(KEY_COLUMN).alias("key"))
            .where(F.col("key").isNotNull())
            .groupBy("key")
            .count()
            .collect()
        )
        exact_counts = {row["key"]: int(row["count"]) for row in exact_rows}
        if not exact_counts:
            raise ValueError("No non-null keys found in the selected Parquet column")

        base_rdd = (
            frame.select(F.col(KEY_COLUMN).alias("key"))
            .where(F.col("key").isNotNull())
            .rdd
            .map(lambda row: (row["key"], 1))
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        input_rows = base_rdd.count()
        exact_total = sum(exact_counts.values())
        if input_rows != exact_total:
            raise AssertionError(
                f"Input count ({input_rows}) != exact key-frequency total ({exact_total})"
            )

        plan = build_partition_plan(
            exact_counts,
            partition_count=PARTITION_COUNT,
            sample_rate=1.0,  # full-scan oracle frequencies; no sampling correction
            high_weight_fraction=HIGH_WEIGHT_FRACTION,
            tolerance=HWKP_TOLERANCE,
            seed=RANDOM_SEED,
        )
        mapping = plan["all_assignments"]
        if len(mapping) != len(exact_counts):
            raise AssertionError("BPAG-R mapping does not cover every distinct key")
        if set(mapping) != set(exact_counts):
            raise AssertionError("BPAG-R mapping key set differs from exact key set")

        broadcast_mapping = spark.sparkContext.broadcast(mapping)
        bpag_partition_func = make_bpag_partitioner(broadcast_mapping)

        print(f"Input rows: {input_rows}")
        print(f"Distinct keys: {len(exact_counts)}")
        print(f"Mapped keys: {len(mapping)}")
        print("Key-frequency mode: EXACT FULL-SCAN ORACLE")
        print("Running one warm-up per strategy...")

        for strategy in ("HASH", "BPAG_R_ORACLE"):
            run_one(base_rdd, strategy, PARTITION_COUNT, bpag_partition_func)

        print(f"Running {MEASURED_RUNS} measured repetitions per strategy...")
        detailed_rows = []
        for strategy in ("HASH", "BPAG_R_ORACLE"):
            for repetition in range(1, MEASURED_RUNS + 1):
                metrics, _ = run_one(
                    base_rdd, strategy, PARTITION_COUNT, bpag_partition_func
                )
                metrics["dataset"] = DATASET_NAME
                metrics["repetition"] = repetition
                metrics["key_frequency_mode"] = "EXACT_ORACLE"
                detailed_rows.append(metrics)
                print(
                    f"{strategy} run {repetition}: "
                    f"max/avg={metrics['max_to_average']:.4f}, "
                    f"max/median={metrics['max_to_median']:.4f}, "
                    f"seconds={metrics['partition_seconds']:.4f}"
                )

        summary_rows = []
        for strategy in ("HASH", "BPAG_R_ORACLE"):
            subset = [r for r in detailed_rows if r["strategy"] == strategy]
            times = [float(r["partition_seconds"]) for r in subset]
            ratios = [float(r["max_to_average"]) for r in subset]
            summary_rows.append({
                "dataset": DATASET_NAME,
                "strategy": strategy,
                "key_frequency_mode": "EXACT_ORACLE",
                "input_rows": input_rows,
                "distinct_keys": len(exact_counts),
                "partitions": PARTITION_COUNT,
                "median_partition_seconds": statistics.median(times),
                "partition_seconds_q1": percentile(times, 0.25),
                "partition_seconds_q3": percentile(times, 0.75),
                "median_max_to_average": statistics.median(ratios),
                "minimum_max_to_average": min(ratios),
                "maximum_max_to_average": max(ratios),
                "warmup_runs": WARMUP_RUNS,
                "measured_runs": MEASURED_RUNS,
            })

        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        detailed_path = OUTPUT_DIR / f"hash_vs_bpag_r_{DATASET_NAME}_runs.csv"
        summary_path = OUTPUT_DIR / f"hash_vs_bpag_r_{DATASET_NAME}_summary.csv"
        write_csv(detailed_path, detailed_rows)
        write_csv(summary_path, summary_rows)

        print("\n========== SUMMARY ==========")
        for row in summary_rows:
            print(
                f"{row['strategy']}: median max/avg="
                f"{row['median_max_to_average']:.4f}; "
                f"median partition seconds="
                f"{row['median_partition_seconds']:.4f}; "
                f"Q1-Q3=[{row['partition_seconds_q1']:.4f}, "
                f"{row['partition_seconds_q3']:.4f}]"
            )
        print(f"Saved detailed runs: {detailed_path}")
        print(f"Saved summary: {summary_path}")
        print("VALIDATION: PASS (row conservation and complete BPAG-R key map)")
        print("NOTE: Oracle-key result; not sampled end-to-end BPAG-R performance.")

        broadcast_mapping.destroy(blocking=True)
        base_rdd.unpersist(blocking=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
