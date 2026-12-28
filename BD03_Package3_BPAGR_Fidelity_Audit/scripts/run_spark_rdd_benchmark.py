#!/usr/bin/env python3
"""Spark 3.5 PySpark RDD-level BPAG-R prototype benchmark.

This is deliberately not described as a Catalyst rule or JVM ShuffleDependency
patch. It measures the partition function using RDD.partitionBy on Spark 3.5.
"""
from __future__ import annotations
import argparse, csv, json, random, statistics, sys, time
from collections import Counter
from pathlib import Path
from pyspark import SparkConf, SparkContext

PACKAGE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PACKAGE))
from src.bpag_r_core import build_bpag_r_plan, sample_partitions


def write_csv(path, rows, fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader(); w.writerows(rows)


def make_zipf_rows(n, distinct, s, seed):
    rng = random.Random(seed)
    keys = [f"key_{i:06d}" for i in range(distinct)]
    weights = [1.0 / (i ** s) for i in range(1, distinct + 1)]
    return rng.choices(keys, weights=weights, k=n)


def sample_partition_with_index(pid, iterator, ratio, seed):
    rows = list(iterator)
    from src.bpag_r_core import step_size_sample_partition
    sample = step_size_sample_partition(rows, ratio, seed + pid)
    counts = dict(Counter(sample))
    yield (pid, counts, len(sample), len(rows))


def partition_digest(pid, iterator):
    counts = Counter()
    row_count = 0
    for key, value in iterator:
        counts[str(key)] += int(value)
        row_count += int(value)
    yield (pid, row_count, len(counts), dict(counts))


def summarize(counts):
    med = statistics.median(counts) if counts else 0
    mean = statistics.mean(counts) if counts else 0
    return {
        "partition_count": len(counts),
        "min_rows": min(counts) if counts else 0,
        "max_rows": max(counts) if counts else 0,
        "median_rows": med,
        "max_to_median_ratio": (max(counts) / med) if med else 0.0,
        "coefficient_of_variation": (statistics.pstdev(counts) / mean) if mean else 0.0,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--output", required=True)
    ap.add_argument("--rows", type=int, default=100000)
    ap.add_argument("--distinct-keys", type=int, default=2000)
    ap.add_argument("--zipf-s", type=float, default=1.0)
    ap.add_argument("--source-partitions", type=int, default=36)
    ap.add_argument("--target-partitions", type=int, default=36)
    ap.add_argument("--sample-ratio", type=float, default=0.15)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--measured-runs", type=int, default=5)
    args = ap.parse_args()

    out = Path(args.output); out.mkdir(parents=True, exist_ok=True)
    conf = (SparkConf().setAppName("BD03_BPAGR_RDD_Prototype")
            .setMaster("local[4]")
            .set("spark.driver.memory", "2g")
            .set("spark.ui.enabled", "false")
            .set("spark.serializer", "org.apache.spark.serializer.JavaSerializer"))
    sc = SparkContext.getOrCreate(conf)
    sc.setLogLevel("WARN")
    try:
        rows = make_zipf_rows(args.rows, args.distinct_keys, args.zipf_s, args.seed)
        source = sc.parallelize(rows, args.source_partitions).cache()
        source.count()  # materialize input outside measured partitioning actions
        pairs = source.map(lambda k: (k, 1)).cache()
        pairs.count()

        sampled = source.mapPartitionsWithIndex(
            lambda pid, it: sample_partition_with_index(pid, it, args.sample_ratio, args.seed)
        ).collect()
        sampled_frequency = {}
        sampled_count = 0
        input_count = 0
        for _pid, freq, n_sampled, n_input in sampled:
            sampled_count += n_sampled
            input_count += n_input
            for key, count in freq.items():
                sampled_frequency[key] = sampled_frequency.get(key, 0) + int(count)
        if input_count != args.rows or not sampled_frequency:
            raise RuntimeError("Sampling input/output count guard failed.")
        plan = build_bpag_r_plan(sampled_frequency, args.sample_ratio, args.target_partitions, hash_seed=args.seed)

        exact = Counter(rows)
        run_rows = []
        for strategy in ("SPARK_DEFAULT_PARTITIONBY", "BPAG_R_PARTITIONBY"):
            partition_fn = None if strategy == "SPARK_DEFAULT_PARTITIONBY" else plan.get_partition
            for run_id in range(args.measured_runs + 1):
                start = time.perf_counter()
                if partition_fn is None:
                    partitioned = pairs.partitionBy(args.target_partitions)
                else:
                    partitioned = pairs.partitionBy(args.target_partitions, partition_fn)
                digests = partitioned.mapPartitionsWithIndex(partition_digest).collect()
                elapsed = time.perf_counter() - start
                recovered = Counter()
                part_counts = [0] * args.target_partitions
                for pid, row_count, _key_count, key_counts in digests:
                    part_counts[int(pid)] = int(row_count)
                    recovered.update({k: int(v) for k, v in key_counts.items()})
                valid = (recovered == exact and sum(part_counts) == args.rows)
                if not valid:
                    raise RuntimeError(f"Correctness validation failed for {strategy} run {run_id}.")
                record = {
                    "strategy": strategy,
                    "run_type": "WARMUP" if run_id == 0 else "MEASURED",
                    "run_id": run_id,
                    "runtime_seconds": round(elapsed, 6),
                    "correctness": "PASS",
                    **summarize(part_counts),
                }
                run_rows.append(record)
                print(f"{strategy} {record['run_type']} {run_id} {elapsed:.4f}s max/median={record['max_to_median_ratio']:.3f} PASS")

        fields = ["strategy", "run_type", "run_id", "runtime_seconds", "correctness", "partition_count",
                  "min_rows", "max_rows", "median_rows", "max_to_median_ratio", "coefficient_of_variation"]
        write_csv(out / "spark_rdd_benchmark_runs.csv", run_rows, fields)
        measured = [r for r in run_rows if r["run_type"] == "MEASURED"]
        summaries = []
        for strategy in sorted({r["strategy"] for r in measured}):
            grp = [r for r in measured if r["strategy"] == strategy]
            summaries.append({
                "strategy": strategy,
                "measured_runs": len(grp),
                "median_runtime_seconds": statistics.median(r["runtime_seconds"] for r in grp),
                "median_max_to_median_ratio": statistics.median(r["max_to_median_ratio"] for r in grp),
                "all_correct": all(r["correctness"] == "PASS" for r in grp),
            })
        write_csv(out / "spark_rdd_benchmark_summary.csv", summaries,
                  ["strategy", "measured_runs", "median_runtime_seconds", "median_max_to_median_ratio", "all_correct"])
        summary = {
            "status": "PASS_SPARK_RDD_LEVEL_PROTOTYPE",
            "spark_version": sc.version,
            "rows": args.rows,
            "distinct_keys": len(exact),
            "zipf_s": args.zipf_s,
            "source_partitions": args.source_partitions,
            "target_partitions": args.target_partitions,
            "sample_ratio": args.sample_ratio,
            "sampled_rows": sampled_count,
            "sampled_distinct_keys": len(sampled_frequency),
            "measured_runs_per_strategy": args.measured_runs,
            "correctness_validations": len(run_rows),
            "correctness_failures": 0,
            "scope": "PySpark RDD.partitionBy prototype; not JVM Partitioner patch; not Catalyst rule.",
            "summary": summaries,
        }
        (out / "spark_rdd_benchmark_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(json.dumps(summary, indent=2))
        print("Spark RDD BPAG-R outputs:", out)
    finally:
        sc.stop()


if __name__ == "__main__":
    main()
