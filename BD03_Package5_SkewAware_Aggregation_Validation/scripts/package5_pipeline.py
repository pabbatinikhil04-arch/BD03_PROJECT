from __future__ import annotations

import argparse
import bisect
import csv
import json
import random
import statistics
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Tuple

from aggregation_core import (
    detection_scores, murmur3_32, partition_load_metrics,
    salt_for_row, select_top_keys,
)


def write_csv(path: Path, rows, fieldnames=None):
    rows = list(rows)
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows and not fieldnames:
        path.write_text("", encoding="utf-8")
        return
    fields = fieldnames or list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def make_zipf_rows(n_rows: int, n_keys: int, exponent: float, seed: int):
    weights = [1.0 / ((i + 1) ** exponent) for i in range(n_keys)]
    total = sum(weights)
    cumulative, running = [], 0.0
    for weight in weights:
        running += weight / total
        cumulative.append(running)
    rng = random.Random(seed)
    # row_id is unique and stable; it is used only to distribute selected hot keys.
    return [(bisect.bisect_left(cumulative, rng.random()), row_id)
            for row_id in range(n_rows)]


def make_local_combiner(heavy_keys=None, salt_buckets=8):
    heavy = set(heavy_keys or [])
    if not heavy:
        def combine_default(iterator):
            counts = defaultdict(int)
            for key, _row_id in iterator:
                counts[int(key)] += 1
            for key, count in counts.items():
                yield (key, count)
        return combine_default

    def combine_salted(iterator):
        counts = defaultdict(int)
        for key, row_id in iterator:
            key = int(key)
            salt = salt_for_row(int(row_id), salt_buckets) if key in heavy else 0
            counts[(key, salt)] += 1
        for group, count in counts.items():
            yield (group, count)
    return combine_salted


def aggregate_partition(iterator):
    counts = defaultdict(int)
    for key, count in iterator:
        counts[key] += int(count)
    for key, count in counts.items():
        yield (key, count)


def count_partition(index, iterator):
    n = sum(1 for _ in iterator)
    yield (int(index), int(n))


def stable_key_partition(key, partitions):
    return murmur3_32(key) % partitions


def stable_salted_partition(group, partitions):
    return murmur3_32(f"{int(group[0])}|{int(group[1])}") % partitions


def as_result_map(rows, salted):
    result = {}
    for key, count in rows:
        original_key = int(key[0]) if salted else int(key)
        result[original_key] = result.get(original_key, 0) + int(count)
    return result


def run_strategy(source, strategy, heavy_keys, partitions, salt_buckets, storage_level):
    """Run a full map-side-combine + shuffle + aggregation pipeline.

    The salt strategies add a second merge by the original key. The partition
    load metric counts map-side-combined records entering the first shuffle.
    """
    salted = strategy != "SPARK_DEFAULT_REDUCEBYKEY"
    combiner = make_local_combiner(heavy_keys if salted else None, salt_buckets)
    local_partials = source.mapPartitions(combiner)

    if salted:
        partition_func = lambda group: stable_salted_partition(group, partitions)
    else:
        partition_func = lambda key: stable_key_partition(key, partitions)

    start = time.perf_counter()
    shuffled = local_partials.partitionBy(partitions, partition_func).persist(storage_level)
    shuffle_record_count = shuffled.count()
    loads = [0] * partitions
    for idx, n in shuffled.mapPartitionsWithIndex(count_partition).collect():
        loads[int(idx)] = int(n)

    partials = shuffled.mapPartitions(aggregate_partition).persist(storage_level)
    partial_group_count = partials.count()

    if salted:
        final_rows = (partials
                      .map(lambda kv: (int(kv[0][0]), int(kv[1])))
                      .reduceByKey(lambda a, b: a + b, partitions)
                      .collect())
    else:
        final_rows = partials.collect()

    elapsed = time.perf_counter() - start
    result_map = as_result_map(final_rows, salted=False)
    metrics = partition_load_metrics(loads)
    metrics.update({
        "first_shuffle_record_count": int(shuffle_record_count),
        "partial_group_count": int(partial_group_count),
        "salted_heavy_key_count": len(heavy_keys) if salted else 0,
        "salt_buckets": salt_buckets if salted else 1,
    })
    partials.unpersist()
    shuffled.unpersist()
    return elapsed, result_map, metrics, loads


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project-root", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--rows", type=int, default=100000)
    ap.add_argument("--keys", type=int, default=2000)
    ap.add_argument("--partitions", type=int, default=36)
    ap.add_argument("--sample-ratio", type=float, default=0.15)
    ap.add_argument("--top-fraction", type=float, default=0.01)
    ap.add_argument("--salt-buckets", type=int, default=8)
    ap.add_argument("--measured-runs", type=int, default=5)
    args = ap.parse_args()

    if args.rows <= 0 or args.keys <= 0 or args.partitions <= 0:
        raise ValueError("rows, keys, and partitions must be positive")
    if not (0 < args.sample_ratio <= 1):
        raise ValueError("sample-ratio must be in (0, 1]")
    if args.salt_buckets < 2:
        raise ValueError("salt-buckets must be at least 2")

    project_root = Path(args.project_root).resolve()
    out = Path(args.output).resolve()
    out.mkdir(parents=True, exist_ok=True)
    event_dir = (project_root / "logs" / "spark-events-local" /
                 "skew_aware_aggregation_v1" / out.name)
    event_dir.mkdir(parents=True, exist_ok=True)
    event_uri = event_dir.resolve().as_uri()

    from pyspark import StorageLevel
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder
             .appName("BD03_SkewAware_TwoStage_Aggregation_Package5")
             .config("spark.sql.shuffle.partitions", str(args.partitions))
             .config("spark.default.parallelism", str(args.partitions))
             .config("spark.eventLog.enabled", "true")
             .config("spark.eventLog.dir", event_uri)
             .config("spark.eventLog.compress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext

    print("========== PACKAGE 5: SKEW-AWARE TWO-STAGE AGGREGATION ==========")
    print("Spark:", spark.version)
    print("Project root:", project_root)
    print("Event log directory:", event_dir)
    print("Rows / keys / partitions:", args.rows, args.keys, args.partitions)
    print("Sample ratio / top fraction / salt buckets:", args.sample_ratio, args.top_fraction, args.salt_buckets)
    print("Warm-up + measured:", 1, "+", args.measured_runs)

    exponents = [0.5, 1.0, 1.5, 2.0]
    run_rows, summary_rows, selection_rows, detection_rows, load_rows, validation_rows = [], [], [], [], [], []
    failures = 0
    try:
        for ds_idx, exponent in enumerate(exponents):
            dataset = f"zipf-{exponent:.1f}"
            print(f"\n--- {dataset} ---")
            rows = make_zipf_rows(args.rows, args.keys, exponent, 6200 + ds_idx)
            source = sc.parallelize(rows, args.partitions).persist(StorageLevel.MEMORY_AND_DISK)
            source.count()  # Input generation/materialization is outside measured strategy time.

            exact_counts = dict(
                source.map(lambda kv: (int(kv[0]), 1))
                      .reduceByKey(lambda a, b: a + b, args.partitions).collect()
            )
            sample_n = max(1, min(args.rows, int(args.rows * args.sample_ratio)))
            sample = source.takeSample(False, sample_n, 7200 + ds_idx)
            sample_counts = Counter(int(k) for k, _rid in sample)
            sampled_heavy = select_top_keys(sample_counts, args.keys, args.top_fraction)
            oracle_heavy = select_top_keys(exact_counts, args.keys, args.top_fraction)
            detection = detection_scores(sampled_heavy, oracle_heavy)
            detection_rows.append({"dataset": dataset, "zipf_s": exponent,
                                   "sample_ratio": args.sample_ratio,
                                   "top_fraction": args.top_fraction,
                                   **detection})
            sampled_set, oracle_set = set(sampled_heavy), set(oracle_heavy)
            for key in sorted(exact_counts):
                selection_rows.append({
                    "dataset": dataset,
                    "key": key,
                    "exact_frequency_validation_only": exact_counts[key],
                    "sampled_frequency": sample_counts.get(key, 0),
                    "sampled_selected_heavy": key in sampled_set,
                    "oracle_selected_heavy_diagnostic": key in oracle_set,
                })

            strategies = [
                ("SPARK_DEFAULT_REDUCEBYKEY", []),
                ("SAMPLED_HEAVY_KEY_SALT_8", sampled_heavy),
                ("ORACLE_HEAVY_KEY_SALT_8_DIAGNOSTIC", oracle_heavy),
            ]
            for strategy, heavy in strategies:
                print(f"Strategy: {strategy}; selected heavy keys: {len(heavy)}")
                measured_times, measured_ratios, measured_cvs = [], [], []
                for run_type, run_no in [("WARMUP", 0)] + [("MEASURED", i) for i in range(1, args.measured_runs + 1)]:
                    elapsed, result_map, metrics, loads = run_strategy(
                        source, strategy, heavy, args.partitions, args.salt_buckets, StorageLevel.MEMORY_AND_DISK
                    )
                    all_keys = set(exact_counts) | set(result_map)
                    mismatch = sum(1 for k in all_keys if exact_counts.get(k) != result_map.get(k))
                    correctness = "PASS" if mismatch == 0 and len(result_map) == len(exact_counts) else "FAIL"
                    if correctness != "PASS":
                        failures += 1
                    validation_rows.append({"dataset": dataset, "strategy": strategy,
                                            "run_type": run_type, "run_number": run_no,
                                            "result_keys": len(result_map), "exact_distinct_keys": len(exact_counts),
                                            "mismatched_keys": mismatch,
                                            "correctness": correctness})
                    run_row = {"dataset": dataset, "zipf_s": exponent, "strategy": strategy,
                               "run_type": run_type, "run_number": run_no,
                               "runtime_seconds": elapsed, **metrics, "correctness": correctness}
                    run_rows.append(run_row)
                    for partition_id, partition_rows in enumerate(loads):
                        load_rows.append({"dataset": dataset, "strategy": strategy,
                                          "run_type": run_type, "run_number": run_no,
                                          "partition_id": partition_id,
                                          "first_shuffle_input_records": partition_rows})
                    print(f"  {run_type} {run_no}: {elapsed:.4f}s; first-shuffle max/median="
                          f"{metrics['max_to_median_nonempty_ratio']:.3f}; correctness={correctness}")
                    if run_type == "MEASURED":
                        measured_times.append(elapsed)
                        measured_ratios.append(metrics["max_to_median_nonempty_ratio"] or 0.0)
                        measured_cvs.append(metrics["coefficient_of_variation_all_partitions"] or 0.0)

                summary_rows.append({
                    "dataset": dataset, "zipf_s": exponent, "strategy": strategy,
                    "measured_runs": len(measured_times), "partition_count": args.partitions,
                    "salt_buckets": args.salt_buckets if "SALT" in strategy else 1,
                    "selected_heavy_keys": len(heavy),
                    "median_runtime_seconds": statistics.median(measured_times),
                    "median_first_shuffle_max_to_median_ratio": statistics.median(measured_ratios),
                    "median_first_shuffle_coefficient_of_variation": statistics.median(measured_cvs),
                    "all_correct": all(
                        r["correctness"] == "PASS" for r in validation_rows
                        if r["dataset"] == dataset and r["strategy"] == strategy and r["run_type"] == "MEASURED"
                    ),
                })
            source.unpersist()

        write_csv(out / "strategy_runs.csv", run_rows)
        write_csv(out / "strategy_summary.csv", summary_rows)
        write_csv(out / "heavy_key_selection.csv", selection_rows)
        write_csv(out / "heavy_key_detection_summary.csv", detection_rows)
        write_csv(out / "first_shuffle_partition_loads.csv", load_rows)
        write_csv(out / "correctness_validation.csv", validation_rows)

        report = {
            "status": "PASS" if failures == 0 and len(validation_rows) == len(exponents) * 3 * (args.measured_runs + 1) else "FAIL",
            "spark_version": spark.version,
            "datasets": [f"zipf-{s:.1f}" for s in exponents],
            "rows_per_dataset": args.rows,
            "key_domain_size_per_dataset": args.keys,
            "note_on_distinct_keys": "Zipf draws may not instantiate every key in the configured key domain; correctness is checked against all keys actually present in the exact input scan.",
            "partitions": args.partitions,
            "sample_ratio": args.sample_ratio,
            "top_fraction": args.top_fraction,
            "salt_buckets": args.salt_buckets,
            "strategies": [x[0] for x in strategies],
            "measured_runs_per_strategy_per_dataset": args.measured_runs,
            "warmups_per_strategy_per_dataset": 1,
            "correctness_validation_rows": len(validation_rows),
            "correctness_failures": failures,
            "event_log_directory": str(event_dir),
            "scope_note": "Two-stage aggregation-specific salting extension. It is not the original BPAG partitioner, not a JVM Partitioner patch, and not a Catalyst rule.",
            "metric_note": "First-shuffle partition loads count map-side-combined key groups entering the first shuffle; they are not raw input-row task times.",
            "oracle_note": "Oracle-selected heavy keys are diagnostic upper-bound information only; the sampled strategy uses sampled counts for its key selection.",
        }
        (out / "package5_summary.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        (out / "package5_report.txt").write_text(
            "PACKAGE 5 RESULT SUMMARY\n"
            f"Status: {report['status']}\n"
            f"Spark: {spark.version}\n"
            f"Correctness failures: {failures}\n"
            "Review strategy_summary.csv for runtime and first-shuffle load balance.\n"
            "This tests a salted two-stage aggregation extension, not original BPAG reproduction.\n",
            encoding="utf-8",
        )
        print("\n========== PACKAGE 5 COMPLETE ==========")
        print("Status:", report["status"])
        print("Correctness validation rows:", len(validation_rows))
        print("Correctness failures:", failures)
        print("Output:", out)
        if failures:
            raise SystemExit(3)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
