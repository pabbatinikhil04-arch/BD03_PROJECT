from __future__ import annotations
import argparse
import bisect
import csv
import json
import math
import random
import statistics
import time
from collections import Counter
from pathlib import Path

from bpag_granularity import recommend_partitions, build_key_partition_map, murmur3_32


def write_csv(path: Path, rows, fieldnames=None):
    rows = list(rows)
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows and not fieldnames:
        path.write_text("", encoding="utf-8")
        return
    names = fieldnames or list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=names)
        writer.writeheader()
        writer.writerows(rows)


def latest_package3(project_root: Path):
    root = project_root / "results" / "bpag_r_fidelity_audit_v1"
    runs = sorted(p for p in root.glob("run_*") if p.is_dir()) if root.exists() else []
    if not runs:
        raise FileNotFoundError("No Package 3 run found under results/bpag_r_fidelity_audit_v1")
    latest = runs[-1]
    summary = latest / "spark_rdd" / "spark_rdd_benchmark_summary.json"
    smoke = latest / "python_smoke" / "bpag_r_smoke_summary.json"
    if not summary.exists() or not smoke.exists():
        raise FileNotFoundError(f"Latest Package 3 run is incomplete: {latest}")
    return latest, json.loads(summary.read_text()), json.loads(smoke.read_text())


def make_zipf_rows(n_rows, n_keys, exponent, seed):
    weights = [1.0 / ((i + 1) ** exponent) for i in range(n_keys)]
    total = sum(weights)
    cumulative = []
    running = 0.0
    for w in weights:
        running += w / total
        cumulative.append(running)
    rng = random.Random(seed)
    return [(bisect.bisect_left(cumulative, rng.random()), 1) for _ in range(n_rows)]


def local_partition_counts(iterator):
    total = 0
    for _ in iterator:
        total += 1
    yield total


def key_count_records(iterator):
    counts = Counter()
    for key, value in iterator:
        counts[key] += int(value)
    for key, count in counts.items():
        yield (key, count)


def partition_summary(partition_counts, expected_partitions):
    vals = [0] * expected_partitions
    for idx, count in partition_counts:
        vals[int(idx)] = int(count)
    nonzero = [v for v in vals if v > 0]
    median = statistics.median(nonzero) if nonzero else 0.0
    mean = statistics.mean(vals) if vals else 0.0
    sd = statistics.pstdev(vals) if len(vals) > 1 else 0.0
    return {
        "partition_count": expected_partitions,
        "total_rows": sum(vals),
        "min_partition_rows": min(vals) if vals else 0,
        "max_partition_rows": max(vals) if vals else 0,
        "median_nonempty_partition_rows": median,
        "max_to_median_ratio": (max(vals) / median) if median else None,
        "coefficient_of_variation": (sd / mean) if mean else None,
        "nonempty_partitions": len(nonzero),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project-root", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--rows", type=int, default=100000)
    ap.add_argument("--keys", type=int, default=2000)
    ap.add_argument("--cores", type=int, default=36)
    ap.add_argument("--sample-ratio", type=float, default=0.15)
    ap.add_argument("--measured-runs", type=int, default=5)
    args = ap.parse_args()

    project_root = Path(args.project_root).resolve()
    out = Path(args.output).resolve()
    out.mkdir(parents=True, exist_ok=True)
    p3_path, p3_summary, p3_smoke = latest_package3(project_root)
    (out / "package3_reference.json").write_text(json.dumps({
        "package3_run": str(p3_path),
        "spark_rdd_status": p3_summary.get("status"),
        "spark_rdd_scope": p3_summary.get("scope"),
        "smoke_status": p3_smoke.get("status"),
    }, indent=2), encoding="utf-8")

    # Match the proven event-log URI handling used by Package 2: construct
    # the file URI from pathlib.Path.as_uri(), rather than concatenating
    # "file://" with an absolute path in the shell launcher.
    event_dir = (project_root / "logs" / "spark-events-local" /
                 "bpag_r_granularity_validation_v1" / out.name)
    event_dir.mkdir(parents=True, exist_ok=True)
    event_dir_uri = event_dir.resolve().as_uri()

    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("BD03_BPAGR_Granularity_Validation_Package4")
             .config("spark.sql.shuffle.partitions", str(args.cores))
             .config("spark.default.parallelism", str(args.cores))
             .config("spark.eventLog.enabled", "true")
             .config("spark.eventLog.dir", event_dir_uri)
             .config("spark.eventLog.compress", "false")
             .getOrCreate())
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    print("========== PACKAGE 4: BPAG-R GRANULARITY VALIDATION ==========")
    print("Spark:", spark.version)
    print("Project root:", project_root)
    print("Package 3 reference:", p3_path)
    print("Spark event-log directory:", event_dir)
    print("Rows per Zipf workload:", args.rows)
    print("Source partitions / executor cores:", args.cores)
    print("Sample ratio:", args.sample_ratio)
    print("Warm-up + measured:", 1, "+", args.measured_runs)

    exponents = [0.5, 1.0, 1.5, 2.0]
    all_runs, all_summaries, adjustment_rows, key_map_rows = [], [], [], []
    correctness_validations = 0
    correctness_failures = 0
    try:
        for ds_index, exponent in enumerate(exponents):
            dataset = f"zipf-{exponent:.1f}"
            print(f"\n--- {dataset}: generating {args.rows:,} rows ---")
            rows = make_zipf_rows(args.rows, args.keys, exponent, 4200 + ds_index)
            source = sc.parallelize(rows, args.cores).cache()
            source.count()  # Materialize input outside measured time.
            exact_counts = dict(source.map(lambda kv: (kv[0], int(kv[1]))).reduceByKey(lambda a, b: a + b).collect())
            sample_n = max(1, min(args.rows, int(args.rows * args.sample_ratio)))
            sampled = source.takeSample(False, sample_n, 9200 + ds_index)
            sampled_counts = Counter(str(k) for k, _ in sampled)
            pc = len(sampled)
            vmax = max(sampled_counts.values())
            gran = recommend_partitions(pc, vmax, args.cores)
            target_parts = gran.adjusted_recommended_partitions
            # Practical guard: only proceed with reasonable positive partition counts.
            if target_parts <= 0 or target_parts > args.cores * 8:
                raise RuntimeError(f"Adjusted partition count outside guard: {target_parts}")
            key_map, map_diag = build_key_partition_map(sampled_counts, target_parts)
            estimated_by_key = {k: v / args.sample_ratio for k, v in sampled_counts.items()}
            for key in sorted(exact_counts):
                key_map_rows.append({
                    "dataset": dataset,
                    "key": key,
                    "exact_frequency_validation_only": exact_counts[key],
                    "sampled_frequency": sampled_counts.get(str(key), 0),
                    "estimated_frequency_used_for_plan": estimated_by_key.get(str(key), 0.0),
                    "partition_id": key_map.get(str(key), 0),
                    "in_sample": str(key) in sampled_counts,
                })
            adjustment_rows.append({
                "dataset": dataset,
                **gran.to_dict(),
                **{f"map_{k}": v for k, v in map_diag.items()},
            })
            (out / f"{dataset}_granularity_plan.json").write_text(json.dumps({
                **gran.to_dict(), "key_map_diagnostics": map_diag,
                "note": "GCD adjustment is a deterministic reconstruction policy, not a verbatim reproduction of an unspecified search procedure in the paper."
            }, indent=2), encoding="utf-8")

            strategies = [
                ("SPARK_DEFAULT_PARTITIONBY", args.cores, None),
                ("BPAG_R_ADJUSTED_PARTITIONBY", target_parts, key_map),
            ]
            for strategy, num_parts, mapping in strategies:
                def partition_func(key):
                    # Keys missed by the sample are treated as low-weight and
                    # use deterministic MurmurHash3 fallback.
                    return int(mapping.get(str(key), murmur3_32(key) % num_parts))

                part = source.partitionBy(num_parts) if mapping is None else source.partitionBy(num_parts, partition_func)
                # Warm-up
                start = time.perf_counter()
                warm_loads = part.mapPartitionsWithIndex(
                    lambda idx, it: [(idx, sum(1 for _ in it))]
                ).collect()
                warm_elapsed = time.perf_counter() - start
                warm_stats = partition_summary(warm_loads, num_parts)
                print(f"{strategy} WARMUP {warm_elapsed:.4f}s max/median={warm_stats['max_to_median_ratio']:.3f}")
                all_runs.append({"dataset": dataset, "zipf_s": exponent, "strategy": strategy,
                                 "run_type": "WARMUP", "run_number": 0,
                                 "runtime_seconds": warm_elapsed, **warm_stats,
                                 "correctness": "NOT_CHECKED_WARMUP"})

                last_loads = warm_loads
                for run_no in range(1, args.measured_runs + 1):
                    part = source.partitionBy(num_parts) if mapping is None else source.partitionBy(num_parts, partition_func)
                    start = time.perf_counter()
                    loads = part.mapPartitionsWithIndex(
                        lambda idx, it: [(idx, sum(1 for _ in it))]
                    ).collect()
                    elapsed = time.perf_counter() - start
                    stats = partition_summary(loads, num_parts)
                    last_loads = loads
                    all_runs.append({"dataset": dataset, "zipf_s": exponent, "strategy": strategy,
                                     "run_type": "MEASURED", "run_number": run_no,
                                     "runtime_seconds": elapsed, **stats,
                                     "correctness": "PENDING"})
                    print(f"{strategy} MEASURED {run_no} {elapsed:.4f}s max/median={stats['max_to_median_ratio']:.3f}")

                # Validate the actual key/value multiset once per strategy.
                validated = dict(part.mapPartitions(key_count_records).collect())
                normalized = {int(k): int(v) for k, v in validated.items()}
                correct = normalized == {int(k): int(v) for k, v in exact_counts.items()}
                correctness_validations += 1
                correctness_failures += 0 if correct else 1
                for row in all_runs:
                    if row["dataset"] == dataset and row["strategy"] == strategy and row["run_type"] == "MEASURED":
                        row["correctness"] = "PASS" if correct else "FAIL"
                if not correct:
                    raise RuntimeError(f"Correctness validation failed for {dataset}/{strategy}")

                measured = [r for r in all_runs if r["dataset"] == dataset and r["strategy"] == strategy and r["run_type"] == "MEASURED"]
                med_runtime = statistics.median(r["runtime_seconds"] for r in measured)
                med_ratio = statistics.median(r["max_to_median_ratio"] for r in measured if r["max_to_median_ratio"] is not None)
                med_cv = statistics.median(r["coefficient_of_variation"] for r in measured if r["coefficient_of_variation"] is not None)
                all_summaries.append({
                    "dataset": dataset, "zipf_s": exponent, "strategy": strategy,
                    "measured_runs": len(measured), "partition_count": num_parts,
                    "median_runtime_seconds": med_runtime,
                    "median_max_to_median_ratio": med_ratio,
                    "median_coefficient_of_variation": med_cv,
                    "correctness": "PASS" if correct else "FAIL",
                })
            source.unpersist()

        write_csv(out / "granularity_adjustment.csv", adjustment_rows)
        write_csv(out / "benchmark_runs.csv", all_runs)
        write_csv(out / "benchmark_summary.csv", all_summaries)
        write_csv(out / "key_partition_map.csv", key_map_rows)
        report = {
            "status": "PASS" if correctness_failures == 0 and correctness_validations == 8 else "FAIL",
            "spark_version": spark.version,
            "datasets": [f"zipf-{s:.1f}" for s in exponents],
            "rows_per_dataset": args.rows,
            "keys": args.keys,
            "sample_ratio": args.sample_ratio,
            "source_partitions_executor_cores": args.cores,
            "measured_runs_per_strategy_per_dataset": args.measured_runs,
            "warmups_per_strategy_per_dataset": 1,
            "strategies": ["SPARK_DEFAULT_PARTITIONBY", "BPAG_R_ADJUSTED_PARTITIONBY"],
            "correctness_validations": correctness_validations,
            "correctness_failures": correctness_failures,
            "package3_reference": str(p3_path),
            "important_scope": "RDD-level prototype. Not a JVM Partitioner patch, Spark SQL physical planner extension, or Catalyst rule.",
            "granularity_scope": "Equation 11 raw calculation plus explicit deterministic GCD reconstruction policy; not claimed to be a verbatim implementation of an underspecified paper adjustment search.",
        }
        (out / "package4_summary.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        lines = [
            "# Package 4 — BPAG-R Granularity Validation",
            "",
            f"Status: **{report['status']}**",
            f"Spark: {spark.version}",
            f"Correctness: {correctness_validations} validations, {correctness_failures} failures.",
            f"Datasets: {', '.join(report['datasets'])}.",
            "",
            "The adjusted partition-count calculation is an explicit, deterministic reconstruction policy. It is not presented as a verbatim reproduction of an algorithm the paper does not specify in full.",
            "The experiment is a PySpark RDD key-partitioning prototype. It does not implement a JVM Spark Partitioner patch, Spark SQL physical-planner extension, or Catalyst rule.",
            "",
            "## Output files",
            "- `granularity_adjustment.csv` — raw and adjusted Equation 11 values.",
            "- `benchmark_runs.csv` — warm-up and measured run records.",
            "- `benchmark_summary.csv` — per-dataset strategy medians.",
            "- `key_partition_map.csv` — sampled plan with exact-frequency validation-only column.",
            "- `package3_reference.json` — Package 3 run/status linked to this experiment.",
        ]
        (out / "README_RESULTS.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
        print("\n========== PACKAGE 4 COMPLETE ==========")
        print("Status:", report["status"])
        print("Output:", out)
        print("Correctness validations:", correctness_validations)
        print("Correctness failures:", correctness_failures)
        if correctness_failures:
            raise SystemExit(2)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
