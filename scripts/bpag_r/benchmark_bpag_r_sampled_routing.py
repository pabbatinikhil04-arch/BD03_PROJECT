#!/usr/bin/env python3
"""Compare HASH, oracle-HWKP, and sampled-HWKP routing on the same rows.

The sampled strategy uses only key + estimated_frequency from the sampling
CSV. It deliberately ignores exact_frequency_for_evaluation_only. Sampled
keys are assigned by Algorithm 3 (HWKP); every other key uses a deterministic
MurmurHash3 fallback weighted by the leftover HWKP capacity. This is a
Spark-3.5 driver-built, deterministic LWKP adapter; it is not claimed to be a
literal reproduction of the paper's mutable executor-side Algorithm 4.
"""
from __future__ import annotations

import bisect
import csv
import math
import os
import statistics
import sys
import time
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    ByteType, ShortType, IntegerType, LongType,
    FloatType, DoubleType, DecimalType, StringType,
)

ROOT = Path(__file__).resolve().parents[2]
DATASETS = ["zipf-0.5", "zipf-1.0", "zipf-1.5", "zipf-2.0", "tpcds-sf1"]
KEY_COLUMN = "ss_customer_sk"
PARTITIONS = int(os.environ.get("BPAG_PARTITIONS", "10"))
SAMPLE_RATES = (0.03, 0.15)
SAMPLE_SEED = int(os.environ.get("BPAG_SAMPLE_SEED", "2026"))
HIGH_WEIGHT_FRACTION = 0.20
HWKP_TOLERANCE = 0.92
WARMUP_RUNS = 1
MEASURED_RUNS = 5
HASH_SEED = 42
OUTPUT_DIR = Path(
    os.environ.get(
        "BPAG_OUTPUT_DIR",
        str(ROOT / "results" / "bpag_r" / "sampled_routing")
    )
)

sys.path.insert(0, str(ROOT))
from src.bpag_r.bpag_r_core import (  # noqa: E402
    assign_high_weight_keys,
    murmurhash3_32,
)


def percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    if not ordered:
        return float("nan")
    if len(ordered) == 1:
        return ordered[0]
    pos = (len(ordered) - 1) * q
    lo, hi = math.floor(pos), math.ceil(pos)
    if lo == hi:
        return ordered[lo]
    frac = pos - lo
    return ordered[lo] * (1.0 - frac) + ordered[hi] * frac


def cast_csv_key(value: str, spark_type: Any) -> Any:
    if isinstance(spark_type, (ByteType, ShortType, IntegerType, LongType)):
        return int(value)
    if isinstance(spark_type, (FloatType, DoubleType)):
        return float(value)
    if isinstance(spark_type, DecimalType):
        from decimal import Decimal
        return Decimal(value)
    if isinstance(spark_type, StringType):
        return value
    # The project key is expected to be integral; fail rather than silently
    # creating string keys that would not match the Parquet key values.
    raise TypeError(f"Unsupported key type for CSV conversion: {spark_type}")


def read_sample_estimates(path: Path, spark_type: Any, expected_rate: float) -> dict:
    if not path.exists():
        raise FileNotFoundError(f"Sample estimates file not found: {path}")
    estimates = {}
    with path.open("r", newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        required = {"key", "estimated_frequency", "configured_sample_rate"}
        if not required.issubset(set(reader.fieldnames or [])):
            raise ValueError(f"{path} must contain columns {sorted(required)}")
        for row in reader:
            row_rate = float(row["configured_sample_rate"])
            if abs(row_rate - expected_rate) > 1e-9:
                raise ValueError(f"Sample-rate mismatch in {path}: {row_rate}")
            key = cast_csv_key(row["key"], spark_type)
            estimate = float(row["estimated_frequency"])
            if estimate <= 0 or not math.isfinite(estimate):
                raise ValueError(f"Invalid estimated frequency for key {key!r}: {estimate}")
            if key in estimates:
                raise ValueError(f"Duplicate sampled key in {path}: {key!r}")
            estimates[key] = estimate
    if not estimates:
        raise ValueError(f"No sampled key estimates found in {path}")
    return estimates


def make_weighted_hwjp_lwkp_plan(frequencies: dict, total_weight: float, p: int) -> dict:
    """HWKP from top estimated keys; LWKP is deterministic weighted MurmurHash.

    This uses only the supplied frequency dictionary. For the sampled case,
    that dictionary is created from estimated_frequency only.
    """
    if not frequencies:
        raise ValueError("Cannot build a plan without key-frequency estimates")
    ordered = sorted(frequencies.items(), key=lambda item: (-float(item[1]), str(item[0])))
    high_n = max(1, math.ceil(len(ordered) * HIGH_WEIGHT_FRACTION))
    high_counts = dict(ordered[:high_n])

    high_map, high_loads = assign_high_weight_keys(
        high_counts,
        partition_count=p,
        sample_rate=1.0,  # input frequencies have already been estimated
        tolerance=HWKP_TOLERANCE,
        total_weight=float(total_weight),
    )

    average = float(total_weight) / p
    residual = [max(1.0, average - float(load)) for load in high_loads]
    residual_total = sum(residual)
    slot_total = 1_000_000
    slots = [max(1, int(round(weight / residual_total * slot_total))) for weight in residual]
    cumulative = []
    running = 0
    for count in slots:
        running += count
        cumulative.append(running)
    actual_slot_total = running

    return {
        "high_map": high_map,
        "high_loads": [float(x) for x in high_loads],
        "average_estimated_load": average,
        "high_key_count": len(high_map),
        "weighted_slot_cumulative": cumulative,
        "weighted_slot_total": actual_slot_total,
        "partition_count": p,
        "fallback": "MURMURHASH3_WEIGHTED_BY_RESIDUAL_HWKP_CAPACITY",
    }


def make_route_function(broadcast_plan):
    def route(key):
        plan = broadcast_plan.value
        high_map = plan["high_map"]
        target = high_map.get(key)
        if target is not None:
            return int(target)
        hashed = murmurhash3_32(key, seed=HASH_SEED)
        slot = hashed % plan["weighted_slot_total"]
        return int(bisect.bisect_right(plan["weighted_slot_cumulative"], slot))
    return route


def collect_partition_loads(rdd, p: int) -> list[int]:
    found = rdd.mapPartitionsWithIndex(
        lambda pid, iterator: [(pid, sum(1 for _ in iterator))]
    ).collect()
    loads = [0] * p
    for pid, count in found:
        loads[int(pid)] = int(count)
    return loads


def run_once(base_rdd, strategy: str, p: int, route=None) -> dict:
    start = time.perf_counter()
    if strategy == "HASH":
        routed = base_rdd.partitionBy(p)
    else:
        routed = base_rdd.partitionBy(p, route)
    routed.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        row_count = routed.count()
        loads = collect_partition_loads(routed, p)
    finally:
        routed.unpersist(blocking=True)
    elapsed = time.perf_counter() - start

    if row_count != sum(loads):
        raise AssertionError("Partition load sum differs from routed row count")
    if row_count != base_rdd.count():
        raise AssertionError("Routing changed the number of input rows")

    average = row_count / p
    median = statistics.median(loads)
    return {
        "rows": int(row_count),
        "partitions": p,
        "minimum_partition_rows": min(loads),
        "maximum_partition_rows": max(loads),
        "average_partition_rows": average,
        "median_partition_rows": median,
        "max_to_average": max(loads) / average if average else 0.0,
        "max_to_median": max(loads) / median if median else 0.0,
        "empty_partitions": sum(x == 0 for x in loads),
        "partition_seconds": elapsed,
        "partition_loads": ";".join(str(x) for x in loads),
    }


def validate_aggregation(base_rdd, p: int, route, exact_counts: dict, label: str) -> None:
    actual = dict(
        base_rdd.partitionBy(p, route)
        .reduceByKey(lambda a, b: a + b, numPartitions=p, partitionFunc=route)
        .collect()
    )
    if actual != exact_counts:
        missing = len(set(exact_counts) - set(actual))
        extra = len(set(actual) - set(exact_counts))
        mismatches = sum(
            1 for key in set(actual) & set(exact_counts)
            if actual[key] != exact_counts[key]
        )
        raise AssertionError(
            f"{label} aggregation mismatch: missing={missing}, extra={extra}, "
            f"value_mismatches={mismatches}"
        )


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        raise ValueError(f"No rows to write: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("BD03_BPAG_R_Sampled_vs_Oracle_Routing")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    all_runs = []
    all_summaries = []
    all_audits = []

    try:
        print("========== SAMPLED BPAG-R ROUTING BENCHMARK ==========")
        print("Strategies: HASH, ORACLE_HWKP_WEIGHTED_LWKP, SAMPLED_HWKP_WEIGHTED_LWKP")
        print(f"Partitions={PARTITIONS}; sample seed={SAMPLE_SEED}; measured runs={MEASURED_RUNS}")
        print("Sampled plan reads estimated_frequency only; exact sample-file frequencies are ignored.")

        for dataset in DATASETS:
            parquet_path = ROOT / "data" / "dataset" / dataset / "store_sales.parquet"
            if not parquet_path.exists():
                raise FileNotFoundError(parquet_path)

            print(f"\n================ DATASET: {dataset} ================")
            frame = spark.read.parquet(str(parquet_path))
            if KEY_COLUMN not in frame.columns:
                raise ValueError(f"Missing key column {KEY_COLUMN} in {parquet_path}")
            key_type = frame.schema[KEY_COLUMN].dataType
            key_frame = frame.select(F.col(KEY_COLUMN).alias("key")).where(F.col("key").isNotNull())
            base_rdd = key_frame.rdd.map(lambda row: (row["key"], 1)).persist(StorageLevel.MEMORY_AND_DISK)
            try:
                input_rows = base_rdd.count()
                exact_rows = key_frame.groupBy("key").count().collect()
                exact_counts = {row["key"]: int(row["count"]) for row in exact_rows}
                if sum(exact_counts.values()) != input_rows:
                    raise AssertionError("Exact key counts do not sum to input rows")
                print(f"Input rows={input_rows}; exact distinct keys={len(exact_counts)}")

                oracle_plan = make_weighted_hwjp_lwkp_plan(
                    exact_counts,
                    total_weight=sum(exact_counts.values()),
                    p=PARTITIONS,
                )
                oracle_bc = spark.sparkContext.broadcast(oracle_plan)
                oracle_route = make_route_function(oracle_bc)
                validate_aggregation(base_rdd, PARTITIONS, oracle_route, exact_counts, "Oracle")
                print("Oracle aggregation correctness: PASS")

                for rate in SAMPLE_RATES:
                    rate_label = f"{int(rate * 100)}pct"
                    estimates_path = (
                        ROOT / "results" / "bpag_r" / "sampling_accuracy"
                        / f"estimates_{dataset}_{rate_label}_seed{SAMPLE_SEED}.csv"
                    )
                    sampled_estimates = read_sample_estimates(estimates_path, key_type, rate)
                    unknown_count = len(set(exact_counts) - set(sampled_estimates))
                    unknown_not_in_data = len(set(sampled_estimates) - set(exact_counts))
                    if unknown_not_in_data:
                        raise AssertionError(f"{unknown_not_in_data} sampled keys are absent from input")

                    sampled_plan = make_weighted_hwjp_lwkp_plan(
                        sampled_estimates,
                        total_weight=sum(sampled_estimates.values()),
                        p=PARTITIONS,
                    )
                    sampled_bc = spark.sparkContext.broadcast(sampled_plan)
                    sampled_route = make_route_function(sampled_bc)
                    validate_aggregation(base_rdd, PARTITIONS, sampled_route, exact_counts, "Sampled")
                    print(
                        f"Rate={rate:.0%}; sampled keys={len(sampled_estimates)}; "
                        f"unseen keys={unknown_count}; sampled aggregation: PASS"
                    )

                    strategy_routes = {
                        "HASH": None,
                        "ORACLE_HWKP_WEIGHTED_LWKP": oracle_route,
                        "SAMPLED_HWKP_WEIGHTED_LWKP": sampled_route,
                    }
                    plan_for_strategy = {
                        "HASH": None,
                        "ORACLE_HWKP_WEIGHTED_LWKP": oracle_plan,
                        "SAMPLED_HWKP_WEIGHTED_LWKP": sampled_plan,
                    }

                    audit = {
                        "dataset": dataset,
                        "configured_sample_rate": rate,
                        "sample_seed": SAMPLE_SEED,
                        "input_rows": input_rows,
                        "exact_distinct_keys": len(exact_counts),
                        "sampled_distinct_keys": len(sampled_estimates),
                        "unseen_distinct_keys": unknown_count,
                        "high_keys_oracle": oracle_plan["high_key_count"],
                        "high_keys_sampled": sampled_plan["high_key_count"],
                        "sampled_estimated_mass": sum(sampled_estimates.values()),
                        "sampled_estimated_mass_over_input": sum(sampled_estimates.values()) / input_rows,
                        "fallback": sampled_plan["fallback"],
                        "oracle_aggregation_validation": "PASS",
                        "sampled_aggregation_validation": "PASS",
                    }
                    all_audits.append(audit)

                    for strategy, route in strategy_routes.items():
                        for _ in range(WARMUP_RUNS):
                            run_once(base_rdd, strategy, PARTITIONS, route)
                        measured = []
                        for repetition in range(1, MEASURED_RUNS + 1):
                            result = run_once(base_rdd, strategy, PARTITIONS, route)
                            result.update({
                                "dataset": dataset,
                                "configured_sample_rate": rate,
                                "sample_seed": SAMPLE_SEED,
                                "strategy": strategy,
                                "repetition": repetition,
                                "key_frequency_mode": (
                                    "NOT_APPLICABLE" if strategy == "HASH"
                                    else "EXACT_ORACLE" if strategy == "ORACLE_HWKP_WEIGHTED_LWKP"
                                    else "SAMPLED_ESTIMATES"
                                ),
                                "sampled_distinct_keys": len(sampled_estimates),
                                "unseen_distinct_keys": unknown_count,
                                "high_keys": (
                                    0 if plan_for_strategy[strategy] is None
                                    else plan_for_strategy[strategy]["high_key_count"]
                                ),
                            })
                            measured.append(result)
                            all_runs.append(result)
                            print(
                                f"{strategy} rate={rate:.0%} run={repetition}: "
                                f"max/avg={result['max_to_average']:.4f}; "
                                f"seconds={result['partition_seconds']:.4f}"
                            )

                        times = [float(x["partition_seconds"]) for x in measured]
                        ratios = [float(x["max_to_average"]) for x in measured]
                        all_summaries.append({
                            "dataset": dataset,
                            "configured_sample_rate": rate,
                            "sample_seed": SAMPLE_SEED,
                            "strategy": strategy,
                            "input_rows": input_rows,
                            "exact_distinct_keys": len(exact_counts),
                            "sampled_distinct_keys": len(sampled_estimates),
                            "unseen_distinct_keys": unknown_count,
                            "partitions": PARTITIONS,
                            "median_max_to_average": statistics.median(ratios),
                            "min_max_to_average": min(ratios),
                            "max_max_to_average": max(ratios),
                            "median_partition_seconds": statistics.median(times),
                            "partition_seconds_q1": percentile(times, 0.25),
                            "partition_seconds_q3": percentile(times, 0.75),
                            "warmup_runs": WARMUP_RUNS,
                            "measured_runs": MEASURED_RUNS,
                        })

                    sampled_bc.destroy(blocking=True)
                oracle_bc.destroy(blocking=True)
            finally:
                base_rdd.unpersist(blocking=True)

        write_csv(OUTPUT_DIR / "sampled_routing_runs.csv", all_runs)
        write_csv(OUTPUT_DIR / "sampled_routing_summary.csv", all_summaries)
        write_csv(OUTPUT_DIR / "sampled_routing_plan_audit.csv", all_audits)

        print("\n========== SAMPLED ROUTING COMPLETE ==========")
        print("Run rows:", len(all_runs))
        print("Summary rows:", len(all_summaries))
        print("Plan audit rows:", len(all_audits))
        print("Saved:", OUTPUT_DIR / "sampled_routing_runs.csv")
        print("Saved:", OUTPUT_DIR / "sampled_routing_summary.csv")
        print("Saved:", OUTPUT_DIR / "sampled_routing_plan_audit.csv")
        print("VALIDATION: PASS")
        print("NOTE: Weighted MurmurHash LWKP is a deterministic Spark 3.5 adaptation, not literal executor-state Algorithm 4.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
