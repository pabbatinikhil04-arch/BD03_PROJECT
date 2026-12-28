from __future__ import annotations

import csv
import json
import math
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

from package9_core import rank_overlap_candidates

PROJECT_ROOT = Path(os.environ.get("BD03_PROJECT_ROOT", Path(__file__).resolve().parents[3])).resolve()
DATA_ROOT = PROJECT_ROOT / "data/dataset/job-imdb/parquet_named"
OUT = Path(os.environ["BD03_PACKAGE9_OUT"]).resolve()
EVENT_DIR = Path(os.environ["BD03_PACKAGE9_EVENT_DIR"]).resolve()
TABLES = ["cast_info", "movie_info", "movie_keyword", "movie_companies"]
FRACTIONS = [0.01, 0.02, 0.05]
ROW_CAP = int(os.environ.get("BD03_PACKAGE9_ROW_CAP", "1000000"))
PARTITIONS = int(os.environ.get("BD03_PACKAGE9_PARTITIONS", "36"))
SALT_BUCKETS = int(os.environ.get("BD03_PACKAGE9_SALT_BUCKETS", "8"))
MEASURED_RUNS = 5


def write_csv(path: Path, rows: list[dict], fields: list[str] | None = None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if fields is None:
        fields = list(rows[0].keys()) if rows else []
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def metric_row(df):
    row = df.agg(
        F.count(F.lit(1)).alias("join_rows"),
        F.sum(F.col("left_token")).cast("long").alias("sum_left_tokens"),
        F.sum(F.col("right_token")).cast("long").alias("sum_right_tokens"),
    ).first()
    return {
        "join_rows": int(row["join_rows"]),
        "sum_left_tokens": int(row["sum_left_tokens"] or 0),
        "sum_right_tokens": int(row["sum_right_tokens"] or 0),
    }


def median(values):
    vals = sorted(values)
    n = len(vals)
    if n == 0:
        return float("nan")
    return vals[n // 2] if n % 2 else (vals[n // 2 - 1] + vals[n // 2]) / 2


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "physical_plans").mkdir(exist_ok=True)
    spark = (SparkSession.builder.appName("BD03_JOB_Shared_Heavy_Key_Join_Package9")
             .config("spark.sql.shuffle.partitions", str(PARTITIONS))
             .config("spark.default.parallelism", str(PARTITIONS))
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.eventLog.enabled", "true")
             .config("spark.eventLog.dir", EVENT_DIR.as_uri())
             .config("spark.driver.memory", "2g")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    print("========== PACKAGE 9: JOB SHARED HEAVY-KEY JOIN ==========")
    print("Spark:", spark.version)
    print("JOB root:", DATA_ROOT)
    print("rank fractions:", FRACTIONS, "row cap:", ROW_CAP, "salt buckets:", SALT_BUCKETS)

    frequencies = {}
    top_counts = {}
    distinct_counts = {}
    input_frames = {}
    table_profile = []
    try:
        for table in TABLES:
            path = DATA_ROOT / table
            if not path.exists():
                raise FileNotFoundError(f"Missing JOB Parquet directory: {path}")
            base = (spark.read.parquet(str(path))
                    .select(F.col("movie_id").cast("string").alias("movie_id"))
                    .filter(F.col("movie_id").isNotNull())
                    .persist(StorageLevel.MEMORY_AND_DISK))
            row_count = base.count()
            input_frames[table] = base
            freq = base.groupBy("movie_id").count().persist(StorageLevel.MEMORY_AND_DISK)
            distinct = freq.count()
            # Collect only the top 5% of distinct IDs, enough for all sensitivity cutoffs.
            take_n = max(1, math.ceil(distinct * max(FRACTIONS)))
            top_rows = freq.orderBy(F.desc("count"), F.asc("movie_id")).limit(take_n).collect()
            counts = [(str(r["movie_id"]), int(r["count"])) for r in top_rows]
            frequencies[table] = freq
            top_counts[table] = counts
            distinct_counts[table] = distinct
            max_freq = counts[0][1] if counts else 0
            table_profile.append({"table": table, "row_count": row_count, "distinct_movie_ids": distinct,
                                  "top_5pct_keys_loaded": len(counts), "max_frequency": max_freq})
            print(f"Profiled {table}: rows={row_count:,}, distinct={distinct:,}, top5pct={len(counts):,}")

        pair_rows = []
        sensitivity_rows = []
        pairs = []
        for i, left_table in enumerate(TABLES):
            for right_table in TABLES[i + 1:]:
                candidates = rank_overlap_candidates(
                    top_counts[left_table], top_counts[right_table], FRACTIONS, ROW_CAP,
                    total_left_distinct=distinct_counts[left_table],
                    total_right_distinct=distinct_counts[right_table],
                )
                for cand in candidates:
                    sensitivity_rows.append({"left_table": left_table, "right_table": right_table, **cand,
                                             "row_cap": ROW_CAP})
                selected = next((c for c in candidates if c["safe_candidate_count"] > 0), None)
                if selected:
                    item = {"left_table": left_table, "right_table": right_table, **selected,
                            "within_cap": True, "row_cap": ROW_CAP}
                    pair_rows.append(item)
                    pairs.append(item)
                    print(f"Candidate {left_table} x {right_table}: key={selected['movie_id']} "
                          f"freqs={selected['left_frequency']}x{selected['right_frequency']} "
                          f"rows={selected['estimated_join_rows']:,} at top-{selected['rank_fraction']:.0%}")
                else:
                    pair_rows.append({"left_table": left_table, "right_table": right_table,
                                      "rank_fraction": max(FRACTIONS), "left_top_n": 0, "right_top_n": 0,
                                      "shared_rank_heavy_keys": 0, "safe_candidate_count": 0,
                                      "movie_id": "", "left_frequency": 0, "right_frequency": 0,
                                      "estimated_join_rows": 0, "within_cap": False, "row_cap": ROW_CAP})
                    print(f"No bounded shared candidate: {left_table} x {right_table}")

        write_csv(OUT / "table_profile.csv", table_profile)
        write_csv(OUT / "rank_overlap_sensitivity.csv", sensitivity_rows)
        write_csv(OUT / "pairwise_heavy_key_candidates.csv", pair_rows)

        runs = []
        validations = []
        summaries = []
        for pair_idx, cand in enumerate(pairs, start=1):
            left_table, right_table, key = cand["left_table"], cand["right_table"], cand["movie_id"]
            left = (input_frames[left_table].filter(F.col("movie_id") == key)
                    .withColumn("left_token", F.monotonically_increasing_id())
                    .select("movie_id", "left_token").persist(StorageLevel.MEMORY_AND_DISK))
            right = (input_frames[right_table].filter(F.col("movie_id") == key)
                     .withColumn("right_token", F.monotonically_increasing_id())
                     .select("movie_id", "right_token").persist(StorageLevel.MEMORY_AND_DISK))
            lc, rc = left.count(), right.count()
            expected = lc * rc
            if expected > ROW_CAP:
                raise RuntimeError(f"Candidate exceeded cap after exact recount: {left_table}/{right_table}/{key}: {expected}")
            if (lc, rc) != (cand["left_frequency"], cand["right_frequency"]):
                raise RuntimeError("Exact recount differs from candidate frequency profile")

            l0 = left.repartition(PARTITIONS, "movie_id").alias("l")
            r0 = right.repartition(PARTITIONS, "movie_id").alias("r")
            default_join = l0.join(r0, F.col("l.movie_id") == F.col("r.movie_id"), "inner")
            default_result = default_join.select(F.col("l.left_token").alias("left_token"),
                                                 F.col("r.right_token").alias("right_token"))
            plan_default = default_join._jdf.queryExecution().executedPlan().toString()

            left_salted = left.withColumn("salt", F.pmod(F.xxhash64("left_token"), F.lit(SALT_BUCKETS)))
            right_replicated = right.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(SALT_BUCKETS - 1))))
            ls = left_salted.repartition(PARTITIONS, "movie_id", "salt").alias("l")
            rs = right_replicated.repartition(PARTITIONS, "movie_id", "salt").alias("r")
            salted_join = ls.join(rs, (F.col("l.movie_id") == F.col("r.movie_id")) &
                                      (F.col("l.salt") == F.col("r.salt")), "inner")
            salted_result = salted_join.select(F.col("l.left_token").alias("left_token"),
                                               F.col("r.right_token").alias("right_token"))
            plan_salted = salted_join._jdf.queryExecution().executedPlan().toString()
            (OUT / "physical_plans" / f"{left_table}__{right_table}__default.txt").write_text(plan_default, encoding="utf-8")
            (OUT / "physical_plans" / f"{left_table}__{right_table}__salted.txt").write_text(plan_salted, encoding="utf-8")

            strategies = [("SPARK_DEFAULT_JOIN", default_result), (f"SALTED_HEAVY_KEY_JOIN_{SALT_BUCKETS}", salted_result)]
            result_metrics = {}
            for strat_idx, (strategy, result_df) in enumerate(strategies):
                timings = []
                expected_metrics = None
                for run_type, run_number in [("WARMUP", 0)] + [("MEASURED", n) for n in range(1, MEASURED_RUNS + 1)]:
                    start = datetime.now(timezone.utc).timestamp()
                    observed = metric_row(result_df)
                    elapsed = datetime.now(timezone.utc).timestamp() - start
                    ok = observed["join_rows"] == expected
                    if expected_metrics is None:
                        expected_metrics = observed
                    else:
                        ok = ok and observed == expected_metrics
                    if strategy.startswith("SALTED"):
                        baseline = result_metrics.get("SPARK_DEFAULT_JOIN")
                        if baseline is not None:
                            ok = ok and observed == baseline
                    if not ok:
                        raise RuntimeError(f"Join result mismatch for {strategy}, {left_table} x {right_table}: {observed}; expected rows={expected}")
                    if run_type == "MEASURED":
                        timings.append(elapsed)
                    runs.append({"left_table": left_table, "right_table": right_table, "movie_id": key,
                                 "rank_fraction": cand["rank_fraction"], "left_frequency": lc, "right_frequency": rc,
                                 "estimated_join_rows": expected, "strategy": strategy, "run_type": run_type,
                                 "run_number": run_number, "runtime_seconds": elapsed,
                                 "join_rows": observed["join_rows"], "sum_left_tokens": observed["sum_left_tokens"],
                                 "sum_right_tokens": observed["sum_right_tokens"], "correctness": "PASS"})
                    if run_type == "WARMUP":
                        print(f"{left_table} x {right_table} {strategy} WARMUP {elapsed:.3f}s PASS")
                    else:
                        print(f"{left_table} x {right_table} {strategy} MEASURED {run_number} {elapsed:.3f}s PASS")
                result_metrics[strategy] = expected_metrics
                summaries.append({"left_table": left_table, "right_table": right_table, "movie_id": key,
                                  "rank_fraction": cand["rank_fraction"], "left_frequency": lc, "right_frequency": rc,
                                  "estimated_join_rows": expected, "strategy": strategy,
                                  "measured_runs": MEASURED_RUNS, "median_runtime_seconds": median(timings),
                                  "all_correct": True})
            validations.append({"left_table": left_table, "right_table": right_table, "movie_id": key,
                                "left_frequency": lc, "right_frequency": rc, "expected_join_rows": expected,
                                "default_metrics": json.dumps(result_metrics["SPARK_DEFAULT_JOIN"], sort_keys=True),
                                "salted_metrics": json.dumps(result_metrics[f"SALTED_HEAVY_KEY_JOIN_{SALT_BUCKETS}"], sort_keys=True),
                                "correctness": "PASS"})
            left.unpersist(); right.unpersist()

        write_csv(OUT / "benchmark_runs.csv", runs)
        write_csv(OUT / "benchmark_summary.csv", summaries)
        write_csv(OUT / "correctness_validation.csv", validations)
        summary = {
            "status": "PASS_BOUNDED_JOIN_BENCHMARK" if pairs else "NO_SAFE_SHARED_RANK_HEAVY_KEY_FOUND",
            "spark_version": spark.version,
            "tables_profiled": TABLES,
            "pairwise_comparisons": 6,
            "rank_fractions_tested": FRACTIONS,
            "row_cap_per_key": ROW_CAP,
            "candidate_pairs_with_safe_shared_rank_heavy_key": len(pairs),
            "benchmark_pairs_executed": len(validations),
            "strategies": ["SPARK_DEFAULT_JOIN", f"SALTED_HEAVY_KEY_JOIN_{SALT_BUCKETS}"],
            "measured_runs_per_strategy_per_pair": MEASURED_RUNS,
            "warmups_per_strategy_per_pair": 1,
            "correctness_validation_rows": len(validations),
            "correctness_failures": 0,
            "raw_join_materialized": False,
            "join_execution_scope": "bounded single-movie_id equality join followed by aggregate metrics; no joined output rows collected",
            "heavy_key_definition": "top rank fraction among distinct movie_id keys on both sides; sensitivity at 1%, 2%, and 5%; not the Package 8 p99-frequency threshold",
            "oracle_note": "Exact per-key frequencies determine the bounded diagnostic candidate. This is not a sampled selector evaluation.",
            "event_log_directory": str(EVENT_DIR),
            "generated_utc": datetime.now(timezone.utc).isoformat(),
        }
        (OUT / "package9_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print("========== PACKAGE 9 COMPLETE ==========")
        print(json.dumps(summary, indent=2))
    finally:
        for df in input_frames.values():
            try: df.unpersist()
            except Exception: pass
        for df in frequencies.values():
            try: df.unpersist()
            except Exception: pass
        spark.stop()


if __name__ == "__main__":
    main()
