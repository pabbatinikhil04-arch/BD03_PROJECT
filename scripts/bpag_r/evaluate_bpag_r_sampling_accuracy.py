#!/usr/bin/env python3
"""Evaluate BPAG-R step-size sampling frequency estimates against exact counts.

This is a sampling-accuracy diagnostic, not a partition-routing benchmark.
The exact frequencies are used only as evaluation ground truth. The estimate
passed to Algorithm 2 is sampled_count / configured_sampling_rate, exactly once.
"""
from __future__ import annotations

import csv
import math
import os
import statistics
from collections import Counter
from pathlib import Path
from typing import Iterable

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2]
DATASETS = [
    "zipf-0.5",
    "zipf-1.0",
    "zipf-1.5",
    "zipf-2.0",
    "tpcds-sf1",
]
KEY_COLUMN = "ss_customer_sk"
SAMPLE_RATES = (0.03, 0.15)
MU1 = 0.6
MU2 = 0.6
SEEDS = (42, 123, 2026, 31415, 777)
OUTPUT_DIR = ROOT / "results" / "bpag_r" / "sampling_accuracy"


def sample_one_partition(partition_id: int, rows: Iterable, sample_rate: float, seed: int):
    """Run the existing Algorithm 1 implementation independently per input partition."""
    from src.bpag_r.bpag_r_core import step_size_sample

    keys = [row[0] for row in rows]
    if not keys:
        yield (partition_id, 0, 0, {})
        return

    sampled_counts, sampled_rows = step_size_sample(
        [keys],
        sample_rate=sample_rate,
        mu1=MU1,
        mu2=MU2,
        seed=seed + partition_id * 1009,
    )
    yield (partition_id, len(keys), int(sampled_rows), sampled_counts)


def mean_relative_error(exact_counts: dict, estimates: dict, keys: list) -> float:
    if not keys:
        return float("nan")
    return statistics.mean(
        abs(float(estimates.get(key, 0.0)) - float(exact_counts[key]))
        / float(exact_counts[key])
        for key in keys
    )


def evaluate_dataset(spark: SparkSession, dataset: str, rate: float, seed: int) -> tuple[dict, list[dict]]:
    parquet_path = ROOT / "data" / "dataset" / dataset / "store_sales.parquet"
    if not parquet_path.exists():
        raise FileNotFoundError(f"Missing Parquet input: {parquet_path}")

    frame = spark.read.parquet(str(parquet_path))
    if KEY_COLUMN not in frame.columns:
        raise ValueError(f"Missing key column {KEY_COLUMN!r} in {parquet_path}")

    key_frame = (
        frame.select(F.col(KEY_COLUMN).alias("key"))
        .where(F.col("key").isNotNull())
    )
    key_rdd = key_frame.rdd.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        total_rows = key_rdd.count()
        exact_rows = (
            key_frame.groupBy("key")
            .agg(F.count(F.lit(1)).alias("frequency"))
            .collect()
        )
        exact_counts = {row["key"]: int(row["frequency"]) for row in exact_rows}
        if sum(exact_counts.values()) != total_rows:
            raise AssertionError("Exact frequency total differs from non-null input rows")

        sampled_partitions = key_rdd.mapPartitionsWithIndex(
            lambda pid, rows: sample_one_partition(pid, rows, rate, seed)
        ).collect()

        sample_counts = Counter()
        partition_rows = 0
        sampled_rows = 0
        for _pid, input_count, partition_sample_count, partial_counts in sampled_partitions:
            partition_rows += int(input_count)
            sampled_rows += int(partition_sample_count)
            sample_counts.update(partial_counts)

        if partition_rows != total_rows:
            raise AssertionError(
                f"Partition accounting mismatch: {partition_rows} != {total_rows}"
            )
        if sum(sample_counts.values()) != sampled_rows:
            raise AssertionError("Sampled key-count total does not match sampled row count")
        if sampled_rows <= 0:
            raise AssertionError("Sampler returned zero sampled records")
        if not set(sample_counts).issubset(exact_counts):
            raise AssertionError("Sampler returned a key absent from the exact input")

        # Algorithm 2: apply the configured sampling ratio exactly once.
        from src.bpag_r.bpag_r_core import estimate_key_distribution
        estimates = estimate_key_distribution(dict(sample_counts), rate)

        exact_values = list(exact_counts.values())
        squared_errors = []
        absolute_errors = []
        relative_errors = []
        for key, exact_value in exact_counts.items():
            estimate = float(estimates.get(key, 0.0))
            error = estimate - float(exact_value)
            squared_errors.append(error * error)
            absolute_errors.append(abs(error))
            relative_errors.append(abs(error) / float(exact_value))

        mse = statistics.mean(squared_errors)
        rmse = math.sqrt(mse)
        mae = statistics.mean(absolute_errors)
        mape = statistics.mean(relative_errors)

        ordered_exact = sorted(exact_counts, key=lambda k: (-exact_counts[k], str(k)))
        ordered_est = sorted(
            exact_counts,
            key=lambda k: (-float(estimates.get(k, 0.0)), str(k)),
        )
        top10 = ordered_exact[:10]
        top100 = ordered_exact[:100]
        top10_est = set(ordered_est[:10])
        top100_est = set(ordered_est[:100])

        metrics = {
            "dataset": dataset,
            "key_column": KEY_COLUMN,
            "configured_sample_rate": rate,
            "mu1": MU1,
            "mu2": MU2,
            "seed": seed,
            "input_rows_non_null": total_rows,
            "distinct_exact_keys": len(exact_counts),
            "sampled_rows": sampled_rows,
            "actual_sampling_rate": sampled_rows / total_rows,
            "distinct_sampled_keys": len(sample_counts),
            "unobserved_exact_keys": len(exact_counts) - len(sample_counts),
            "MSE_all_keys_zero_imputed": mse,
            "RMSE_all_keys_zero_imputed": rmse,
            "MAE_all_keys_zero_imputed": mae,
            "MAPE_all_keys_zero_imputed": mape,
            "top10_mean_relative_error": mean_relative_error(exact_counts, estimates, top10),
            "top100_mean_relative_error": mean_relative_error(exact_counts, estimates, top100),
            "top10_recall": len(set(top10) & top10_est) / len(top10),
            "top100_recall": len(set(top100) & top100_est) / len(top100),
            "exact_count_total_matches_input": sum(exact_counts.values()) == total_rows,
            "sample_count_matches_partition_sum": sum(sample_counts.values()) == sampled_rows,
            "validation": "PASS",
        }

        estimate_rows = [
            {
                "dataset": dataset,
                "configured_sample_rate": rate,
                "key": key,
                "sampled_count": int(sample_counts[key]),
                "estimated_frequency": float(estimates[key]),
                "exact_frequency_for_evaluation_only": int(exact_counts[key]),
            }
            for key in sorted(sample_counts, key=lambda x: str(x))
        ]

        print(f"\nDATASET: {dataset} | configured rate: {rate:.0%}")
        print(f"Input rows: {total_rows}; exact keys: {len(exact_counts)}")
        print(f"Sampled rows: {sampled_rows}; actual rate: {sampled_rows / total_rows:.5%}")
        print(f"Sampled distinct keys: {len(sample_counts)}")
        print(f"Top-10 MRE: {metrics['top10_mean_relative_error']:.6f}")
        print(f"Top-100 MRE: {metrics['top100_mean_relative_error']:.6f}")
        print(f"Top-100 recall: {metrics['top100_recall']:.4f}")
        print(f"RMSE: {rmse:.4f}; MAPE: {mape:.4f}")
        print("VALIDATION: PASS")
        return metrics, estimate_rows
    finally:
        key_rdd.unpersist(blocking=True)


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        raise ValueError(f"No rows to write: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    selected = os.environ.get("BPAG_DATASETS")
    datasets = selected.split(",") if selected else DATASETS

    spark = (
        SparkSession.builder
        .appName("BD03_BPAG_R_Sampling_Accuracy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    all_metrics = []
    try:
        print("========== BPAG-R SAMPLING ACCURACY EVALUATION ==========")
        print("Exact full-scan frequencies are ground truth for evaluation only.")
        print("Estimation uses sampled_count / configured_sample_rate once.")
        for dataset in datasets:
            for rate in SAMPLE_RATES:
                for seed in SEEDS:
                    metrics, estimate_rows = evaluate_dataset(spark, dataset, rate, seed)
                    all_metrics.append(metrics)
                    rate_label = f"{int(rate * 100)}pct"
                    estimate_path = (
                        OUTPUT_DIR
                        / f"estimates_{dataset}_{rate_label}_seed{seed}.csv"
                    )
                    write_csv(estimate_path, estimate_rows)
                    print(f"Saved sampled estimates: {estimate_path}")

        summary_path = OUTPUT_DIR / "sampling_accuracy_summary.csv"
        write_csv(summary_path, all_metrics)

        grouped = {}
        for row in all_metrics:
            grouped.setdefault((row["dataset"], row["configured_sample_rate"]), []).append(row)
        aggregate_rows = []
        aggregate_fields = (
            "actual_sampling_rate",
            "RMSE_all_keys_zero_imputed",
            "MAPE_all_keys_zero_imputed",
            "top10_mean_relative_error",
            "top100_mean_relative_error",
            "top10_recall",
            "top100_recall",
        )
        for (dataset, rate), rows in sorted(grouped.items()):
            aggregate = {
                "dataset": dataset,
                "configured_sample_rate": rate,
                "seed_count": len(rows),
            }
            for field in aggregate_fields:
                values = [float(item[field]) for item in rows]
                aggregate[f"median_{field}"] = statistics.median(values)
                aggregate[f"min_{field}"] = min(values)
                aggregate[f"max_{field}"] = max(values)
            aggregate_rows.append(aggregate)

        aggregate_path = OUTPUT_DIR / "sampling_accuracy_aggregate.csv"
        write_csv(aggregate_path, aggregate_rows)

        print("\n========== SAMPLING ACCURACY COMPLETE ==========")
        print(f"Dataset-rate-seed cases: {len(all_metrics)}")
        print(f"Aggregate dataset-rate cases: {len(aggregate_rows)}")
        print(f"Saved detailed summary: {summary_path}")
        print(f"Saved aggregate summary: {aggregate_path}")
        print("NOTE: This validates frequency estimation only; it does not yet benchmark sampled BPAG-R routing.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
