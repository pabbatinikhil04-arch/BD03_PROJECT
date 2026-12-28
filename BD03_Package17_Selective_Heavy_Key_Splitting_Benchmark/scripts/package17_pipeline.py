#!/usr/bin/env python3
"""Package 17: selective heavy-key splitting benchmark on bounded JOB joins."""
from __future__ import annotations

import csv
import json
import os
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Tuple

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

from package17_core import select_hot_keys, signature_digest

PROJECT_ROOT = Path.cwd()
PACKAGE_NAME = "BD03_Package17_Selective_Heavy_Key_Splitting_Benchmark"
RESULT_ROOT = PROJECT_ROOT / "results" / "job_heavy_key_splitting_v1"
TABLES = ("cast_info", "movie_info", "movie_keyword", "movie_companies")
PAIRS = (
    ("CAST_INFO_X_MOVIE_INFO", "cast_info", "movie_info"),
    ("CAST_INFO_X_MOVIE_KEYWORD", "cast_info", "movie_keyword"),
    ("CAST_INFO_X_MOVIE_COMPANIES", "cast_info", "movie_companies"),
)
SALT_BUCKETS = (2, 4, 8)
REPETITIONS = int(os.environ.get("BD03_P17_REPETITIONS", "5"))
WARMUPS = int(os.environ.get("BD03_P17_WARMUPS", "1"))
HOT_FRACTION = float(os.environ.get("BD03_P17_HOT_FRACTION", "0.25"))
SHUFFLE_PARTITIONS = int(os.environ.get("BD03_P17_SHUFFLE_PARTITIONS", "36"))


def latest_package14_profile() -> Path:
    override = os.environ.get("BD03_PACKAGE17_COHORT_PROFILE")
    if override:
        path = Path(override).expanduser().resolve()
        if not path.is_file():
            raise FileNotFoundError(f"BD03_PACKAGE17_COHORT_PROFILE not found: {path}")
        return path
    candidates = sorted((PROJECT_ROOT / "results" / "job_cost_telemetry_v1").glob("run_*/cohort_profile.csv"))
    if not candidates:
        raise FileNotFoundError("Could not find Package 14 cohort_profile.csv under results/job_cost_telemetry_v1")
    return candidates[-1]


def read_cohorts(path: Path) -> Dict[str, List[str]]:
    cohorts: Dict[str, List[str]] = {}
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames or not {"cohort", "movie_id"}.issubset(reader.fieldnames):
            raise ValueError(f"Expected cohort,movie_id columns in {path}; found {reader.fieldnames}")
        for row in reader:
            cohort = str(row["cohort"]).strip()
            movie_id = str(row["movie_id"]).strip()
            if cohort and movie_id:
                cohorts.setdefault(cohort, []).append(movie_id)
    for cohort in cohorts:
        cohorts[cohort] = list(dict.fromkeys(cohorts[cohort]))
    if not cohorts:
        raise ValueError("No cohort movie IDs were read")
    return cohorts


def resolve_table_root() -> Path:
    override = os.environ.get("BD03_JOB_PARQUET_ROOT")
    candidates = [Path(override).expanduser().resolve()] if override else [
        PROJECT_ROOT / "data" / "dataset" / "job-imdb" / "parquet_named",
        PROJECT_ROOT / "data" / "job-imdb" / "parquet_named",
        PROJECT_ROOT / "data" / "parquet_named",
    ]
    for candidate in candidates:
        if all((candidate / table).exists() for table in TABLES):
            return candidate
    raise FileNotFoundError("Could not locate JOB Parquet folders cast_info, movie_info, movie_keyword, movie_companies. Set BD03_JOB_PARQUET_ROOT.")


def write_csv(path: Path, rows: List[dict], fields: List[str]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def aggregate_signature(df) -> Tuple[List[Tuple[str, int]], int, int, str]:
    grouped = df.groupBy("movie_id").agg(F.count(F.lit(1)).alias("join_rows")).collect()
    signature = sorted((str(row["movie_id"]), int(row["join_rows"])) for row in grouped)
    total = sum(value for _, value in signature)
    return signature, total, len(signature), signature_digest(signature)


def run_strategy(left, right, hot_keys, strategy: str):
    if strategy == "DEFAULT" or strategy == "AQE":
        joined = left.alias("l").join(right.alias("r"), F.col("l.movie_id") == F.col("r.movie_id"), "inner")
        result = joined.select(F.col("l.movie_id").alias("movie_id"))
        return aggregate_signature(result)

    buckets = int(strategy.split("_")[-1])
    hot_condition_left = F.col("movie_id").isin(hot_keys)
    left_salted = left.withColumn(
        "_p17_salt",
        F.when(hot_condition_left, F.pmod(F.monotonically_increasing_id(), F.lit(buckets))).otherwise(F.lit(0)),
    )
    hot_condition_right = F.col("movie_id").isin(hot_keys)
    right_salted = (
        right.withColumn(
            "_p17_salt_values",
            F.when(hot_condition_right, F.sequence(F.lit(0), F.lit(buckets - 1))).otherwise(F.array(F.lit(0))),
        )
        .withColumn("_p17_salt", F.explode(F.col("_p17_salt_values")))
        .drop("_p17_salt_values")
    )
    joined = left_salted.alias("l").join(
        right_salted.alias("r"),
        (F.col("l.movie_id") == F.col("r.movie_id")) & (F.col("l._p17_salt") == F.col("r._p17_salt")),
        "inner",
    )
    result = joined.select(F.col("l.movie_id").alias("movie_id"))
    return aggregate_signature(result)


def main() -> int:
    if REPETITIONS < 1 or WARMUPS < 0:
        raise ValueError("Repetitions must be >=1 and warmups >=0")
    profile_path = latest_package14_profile()
    cohorts = read_cohorts(profile_path)
    table_root = resolve_table_root()
    run_id = datetime.now().strftime("run_%Y%m%d_%H%M%S")
    out = RESULT_ROOT / run_id
    out.mkdir(parents=True, exist_ok=False)

    spark = (
        SparkSession.builder.appName("BD03_Package17_Selective_Heavy_Key_Splitting_Benchmark")
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
        .config("spark.eventLog.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    timing_rows: List[dict] = []
    correctness_rows: List[dict] = []
    hot_key_rows: List[dict] = []
    workload_rows: List[dict] = []
    strategy_summary: List[dict] = []
    all_pass = True

    try:
        print("========== BD-03 PACKAGE 17: SELECTIVE HEAVY-KEY JOIN SPLITTING ==========")
        print(f"Spark: {spark.version}; Profile: {profile_path}; JOB data: {table_root}")
        print(f"Cohorts: {len(cohorts)}; salt buckets: {SALT_BUCKETS}; warmups={WARMUPS}; repetitions={REPETITIONS}")
        raw_tables = {table: spark.read.parquet(str(table_root / table)) for table in TABLES}

        for cohort, ids in cohorts.items():
            id_values = [str(value) for value in ids]
            selected = {}
            for table in TABLES:
                selected[table] = (
                    raw_tables[table]
                    .where(F.col("movie_id").cast("string").isin(id_values))
                    .persist(StorageLevel.MEMORY_AND_DISK)
                )
                selected[table].count()  # materialize the same bounded input before strategy timing

            for workload_name, left_name, right_name in PAIRS:
                left = selected[left_name]
                right = selected[right_name]
                freq_rows = left.groupBy("movie_id").count().collect()
                frequencies = {row["movie_id"]: int(row["count"]) for row in freq_rows}
                hot_keys = select_hot_keys(frequencies, HOT_FRACTION)
                for row in freq_rows:
                    hot_key_rows.append({
                        "cohort": cohort,
                        "workload": workload_name,
                        "movie_id": str(row["movie_id"]),
                        "left_frequency": int(row["count"]),
                        "selected_as_hot_key": row["movie_id"] in hot_keys,
                        "hot_key_fraction": HOT_FRACTION,
                    })

                workload_id = f"{workload_name}__{cohort}"
                strategies = ["DEFAULT", "AQE"] + [f"HOT_SALT_{b}" for b in SALT_BUCKETS]
                workload_rows.append({
                    "workload": workload_id, "cohort": cohort, "left_table": left_name,
                    "right_table": right_name, "movie_id_count": len(ids),
                    "left_rows": sum(frequencies.values()), "left_distinct_keys": len(frequencies),
                    "hot_key_count": len(hot_keys), "hot_keys": ";".join(str(k) for k in hot_keys),
                })

                reference_signature = None
                reference_digest = None
                for strategy in strategies:
                    spark.conf.set("spark.sql.adaptive.enabled", "true" if strategy == "AQE" else "false")
                    # One independent warmup before collecting measured repetitions.
                    for warmup_index in range(WARMUPS):
                        run_strategy(left, right, hot_keys, strategy)
                    measured_signatures = []
                    for repetition in range(1, REPETITIONS + 1):
                        started = time.perf_counter()
                        signature, total_rows, distinct_keys, digest = run_strategy(left, right, hot_keys, strategy)
                        elapsed = time.perf_counter() - started
                        measured_signatures.append(digest)
                        timing_rows.append({
                            "workload": workload_id, "cohort": cohort, "strategy": strategy,
                            "repetition": repetition, "elapsed_seconds": round(elapsed, 6),
                            "join_output_rows": total_rows, "output_movie_keys": distinct_keys,
                            "output_signature_sha256": digest,
                            "hot_key_count": len(hot_keys), "hot_keys": ";".join(str(k) for k in hot_keys),
                        })
                        if reference_signature is None:
                            reference_signature = signature
                            reference_digest = digest
                        match = signature == reference_signature
                        correctness_rows.append({
                            "workload": workload_id, "cohort": cohort, "strategy": strategy,
                            "repetition": repetition, "matches_default_output": match,
                            "expected_signature_sha256": reference_digest,
                            "actual_signature_sha256": digest,
                            "status": "PASS" if match else "FAIL",
                        })
                        all_pass = all_pass and match
                    strategy_times = [row["elapsed_seconds"] for row in timing_rows if row["workload"] == workload_id and row["strategy"] == strategy]
                    strategy_summary.append({
                        "workload": workload_id, "cohort": cohort, "strategy": strategy,
                        "median_seconds": round(statistics.median(strategy_times), 6),
                        "min_seconds": round(min(strategy_times), 6),
                        "max_seconds": round(max(strategy_times), 6),
                        "join_output_rows": total_rows, "output_movie_keys": distinct_keys,
                        "correctness_all_repetitions": all(x == reference_digest for x in measured_signatures),
                    })
                print(f"{workload_id}: hot_keys={len(hot_keys)}, strategies={len(strategies)}, correctness={'PASS' if all(r['status']=='PASS' for r in correctness_rows if r['workload']==workload_id) else 'FAIL'}")

            for frame in selected.values():
                frame.unpersist()

        # Per-workload relative timing summary. Timings are descriptive; no statistical significance claim.
        by_workload: Dict[str, Dict[str, dict]] = {}
        for row in strategy_summary:
            by_workload.setdefault(row["workload"], {})[row["strategy"]] = row
        comparison_rows = []
        for workload, strategies in by_workload.items():
            base = strategies["DEFAULT"]["median_seconds"]
            aqe = strategies["AQE"]["median_seconds"]
            for strategy, row in strategies.items():
                comparison_rows.append({
                    "workload": workload, "strategy": strategy,
                    "median_seconds": row["median_seconds"],
                    "speedup_vs_default": round(base / row["median_seconds"], 4) if row["median_seconds"] else None,
                    "speedup_vs_aqe": round(aqe / row["median_seconds"], 4) if row["median_seconds"] else None,
                    "is_fastest_in_workload": row["median_seconds"] == min(x["median_seconds"] for x in strategies.values()),
                })

        fields = {
            "timings.csv": (timing_rows, ["workload", "cohort", "strategy", "repetition", "elapsed_seconds", "join_output_rows", "output_movie_keys", "output_signature_sha256", "hot_key_count", "hot_keys"]),
            "correctness.csv": (correctness_rows, ["workload", "cohort", "strategy", "repetition", "matches_default_output", "expected_signature_sha256", "actual_signature_sha256", "status"]),
            "hot_keys.csv": (hot_key_rows, ["cohort", "workload", "movie_id", "left_frequency", "selected_as_hot_key", "hot_key_fraction"]),
            "workloads.csv": (workload_rows, ["workload", "cohort", "left_table", "right_table", "movie_id_count", "left_rows", "left_distinct_keys", "hot_key_count", "hot_keys"]),
            "strategy_summary.csv": (strategy_summary, ["workload", "cohort", "strategy", "median_seconds", "min_seconds", "max_seconds", "join_output_rows", "output_movie_keys", "correctness_all_repetitions"]),
            "comparison.csv": (comparison_rows, ["workload", "strategy", "median_seconds", "speedup_vs_default", "speedup_vs_aqe", "is_fastest_in_workload"]),
        }
        for filename, (rows, header) in fields.items():
            write_csv(out / filename, rows, header)

        summary = {
            "status": "PASS_PACKAGE17_SELECTIVE_HEAVY_KEY_JOIN_BENCHMARK" if all_pass else "FAIL_PACKAGE17_CORRECTNESS_MISMATCH",
            "spark_version": spark.version,
            "input_cohort_profile": str(profile_path),
            "job_parquet_root": str(table_root),
            "cohorts": {name: len(ids) for name, ids in cohorts.items()},
            "workload_count": len(workload_rows),
            "join_pairs": [{"name": name, "left": left, "right": right} for name, left, right in PAIRS],
            "strategies": ["DEFAULT", "AQE"] + [f"HOT_SALT_{b}" for b in SALT_BUCKETS],
            "hot_key_selection": f"exact top {HOT_FRACTION:.0%} of nonzero left-side movie_id frequencies; diagnostic/oracle detector, not a pre-execution learned detector",
            "salting_design": "Split left-side rows for selected hot movie_id keys across salt buckets using monotonically_increasing_id modulo bucket count; replicate matching right-side hot-key rows to all buckets; non-hot keys use salt zero and one right-side copy.",
            "warmups_per_strategy": WARMUPS,
            "measured_repetitions_per_strategy": REPETITIONS,
            "shuffle_partitions": SHUFFLE_PARTITIONS,
            "correctness_rows": len(correctness_rows),
            "correctness_pass_rows": sum(row["status"] == "PASS" for row in correctness_rows),
            "correctness_fail_rows": sum(row["status"] == "FAIL" for row in correctness_rows),
            "timing_rows": len(timing_rows),
            "fastest_strategy_counts": {strategy: sum(row["is_fastest_in_workload"] and row["strategy"] == strategy for row in comparison_rows) for strategy in ["DEFAULT", "AQE"] + [f"HOT_SALT_{b}" for b in SALT_BUCKETS]},
            "scope_limitations": [
                "Pairwise JOB inner joins only; the earlier multiway workloads remain a separate benchmark.",
                "Top-fraction hot-key detection uses exact left-side frequencies as an oracle diagnostic, not a deployable sampled detector.",
                "The output compares exact per-movie aggregate join counts and SHA-256 signatures, not materialized full joined rows.",
                "Single-node WSL Spark run; no Catalyst/JVM extension or multi-node execution.",
                "Runtime values are descriptive for this bounded selected-key workload; statistical significance is not claimed.",
            ],
            "output_directory": str(out),
            "generated_utc": datetime.now(timezone.utc).isoformat(),
        }
        (out / "package17_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        report = [
            "BD-03 PACKAGE 17 — SELECTIVE HEAVY-KEY JOIN SPLITTING",
            f"Status: {summary['status']}",
            f"Spark: {spark.version}",
            f"Workloads: {len(workload_rows)}; timing rows: {len(timing_rows)}; correctness: {summary['correctness_pass_rows']}/{len(correctness_rows)} PASS",
            f"Strategies: {', '.join(summary['strategies'])}",
            f"Hot-key rule: {summary['hot_key_selection']}",
            "This package executes bounded pairwise JOB joins with selective heavy-key salting.",
            "Correctness is checked by exact per-movie aggregate join counts and stable output signatures.",
            "Review comparison.csv and strategy_summary.csv; do not infer statistical significance from medians.",
            "Limitations: oracle hot-key detection, pairwise-only scope, single-node, no Catalyst/JVM integration.",
        ]
        (out / "package17_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")
        print("========== PACKAGE 17 COMPLETE ==========")
        print(json.dumps(summary, indent=2))
        return 0 if all_pass else 2
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
