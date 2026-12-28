from __future__ import annotations

import csv
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

from package10_core import (normalize_group_rows, safe_product, select_safe_ids,
                            stable_checksum, summarize_times, validate_elapsed)

PROJECT_ROOT = Path(os.environ.get("BD03_PROJECT_ROOT", Path(__file__).resolve().parents[3])).resolve()
DATA_ROOT = PROJECT_ROOT / "data/dataset/job-imdb/parquet_named"
OUT = Path(os.environ["BD03_PACKAGE10_OUT"]).resolve()
EVENT_DIR = Path(os.environ["BD03_PACKAGE10_EVENT_DIR"]).resolve()
PACKAGE2_ROOT = PROJECT_ROOT / "results/job_workload_completion_v1"
PACKAGE9_ROOT = PROJECT_ROOT / "results/job_shared_heavy_key_join_v1"
TABLES = {
    "cast_info": "person_id",
    "movie_info": "info_type_id",
    "movie_keyword": "keyword_id",
    "movie_companies": "company_id",
}
PARTITIONS = int(os.environ.get("BD03_PACKAGE10_PARTITIONS", "36"))
SALT_BUCKETS = int(os.environ.get("BD03_PACKAGE10_SALT_BUCKETS", "8"))
MAX_IDS = int(os.environ.get("BD03_PACKAGE10_MAX_IDS", "10"))
PER_KEY_CAP = int(os.environ.get("BD03_PACKAGE10_PER_KEY_CAP", "1000000"))
TOTAL_3WAY_CAP = int(os.environ.get("BD03_PACKAGE10_TOTAL_3WAY_CAP", "3000000"))
TOTAL_4WAY_CAP = int(os.environ.get("BD03_PACKAGE10_TOTAL_4WAY_CAP", "3000000"))
MEASURED_RUNS = 5
STRATEGIES = ["DEFAULT", "AQE", "BROADCAST", "REPARTITION", "SALTED"]


def write_csv(path: Path, rows: list[dict], fields: list[str] | None = None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if fields is None:
        fields = list(rows[0].keys()) if rows else []
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def read_package2_ids() -> list[str]:
    candidates = sorted(PACKAGE2_ROOT.glob("run_*/selected_safe_movie_ids.csv"))
    if not candidates:
        return []
    selected = candidates[-1]
    with selected.open("r", newline="", encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    ids = []
    for row in rows:
        key = row.get("movie_id")
        if key is not None and str(key).strip() != "":
            ids.append(str(key))
    print(f"Package 2 selected-ID source: {selected} ({len(ids)} IDs)")
    return ids


def pick_ids_from_exact_counts(spark) -> tuple[list[str], list[dict]]:
    counts = {}
    for table, attr in TABLES.items():
        path = DATA_ROOT / table
        source = (spark.read.parquet(str(path))
                  .select(F.col("movie_id").cast("string").alias("movie_id"))
                  .filter(F.col("movie_id").isNotNull()))
        counts[table] = source.groupBy("movie_id").count().withColumnRenamed("count", f"{table}_rows")
    joined = counts["cast_info"]
    for table in ("movie_info", "movie_keyword", "movie_companies"):
        joined = joined.join(counts[table], "movie_id", "inner")
    product = (F.col("cast_info_rows") * F.col("movie_info_rows") *
               F.col("movie_keyword_rows") * F.col("movie_companies_rows"))
    est3 = F.col("cast_info_rows") * F.col("movie_info_rows") * F.col("movie_keyword_rows")
    candidates = (joined.withColumn("estimated_3way_rows", est3)
                  .withColumn("estimated_4way_rows", product)
                  .filter(F.col("estimated_4way_rows") <= PER_KEY_CAP)
                  .orderBy(F.asc("estimated_4way_rows"), F.asc("movie_id"))
                  .limit(500).collect())
    rows = [{
        "movie_id": str(r["movie_id"]),
        "cast_info_rows": int(r["cast_info_rows"]),
        "movie_info_rows": int(r["movie_info_rows"]),
        "movie_keyword_rows": int(r["movie_keyword_rows"]),
        "movie_companies_rows": int(r["movie_companies_rows"]),
    } for r in candidates]
    chosen = select_safe_ids(rows, MAX_IDS, PER_KEY_CAP, TOTAL_4WAY_CAP)
    return [r["movie_id"] for r in chosen], chosen


def load_bounded_tables(spark, ids: list[str]):
    frames = {}
    counts = {}
    for table, attr in TABLES.items():
        path = DATA_ROOT / table
        if not path.exists():
            raise FileNotFoundError(f"Missing JOB Parquet directory: {path}")
        df = (spark.read.parquet(str(path))
              .select(F.col("movie_id").cast("string").alias("movie_id"),
                      F.col(attr).alias(attr))
              .filter(F.col("movie_id").isin(ids))
              .filter(F.col("movie_id").isNotNull())
              .persist(StorageLevel.MEMORY_AND_DISK))
        row_count = df.count()
        if row_count <= 0:
            raise RuntimeError(f"No bounded rows for {table}; verify selected movie IDs")
        frames[table] = df
        counts[table] = {str(r["movie_id"]): int(r["count"])
                         for r in df.groupBy("movie_id").count().collect()}
        print(f"Materialized {table}: {row_count:,} rows")
    return frames, counts


def estimate_workloads(ids: list[str], counts: dict[str, dict[str, int]]):
    rows = []
    total3 = total4 = 0
    for movie_id in ids:
        values = [counts[t].get(movie_id, 0) for t in TABLES]
        if not all(values):
            raise RuntimeError(f"Selected movie_id {movie_id} is missing from at least one table")
        est3 = safe_product(values[:3])
        est4 = safe_product(values)
        if est4 > PER_KEY_CAP:
            raise RuntimeError(f"Per-movie 4-way estimate exceeds cap: {movie_id} -> {est4}")
        total3 += est3
        total4 += est4
        rows.append({"movie_id": movie_id, "cast_info_rows": values[0],
                     "movie_info_rows": values[1], "movie_keyword_rows": values[2],
                     "movie_companies_rows": values[3], "estimated_3way_rows": est3,
                     "estimated_4way_rows": est4})
    if total3 > TOTAL_3WAY_CAP or total4 > TOTAL_4WAY_CAP:
        raise RuntimeError(f"Aggregate cardinality guard exceeded: 3way={total3}, 4way={total4}")
    return rows, total3, total4


def replicate_salt(df):
    return df.withColumn("_salt", F.explode(F.sequence(F.lit(0), F.lit(SALT_BUCKETS - 1))))


def build_workload(frames, workload: str, strategy: str, salted_cast=None):
    if workload == "3WAY_INFO_TYPE":
        tables = ["cast_info", "movie_info", "movie_keyword"]
        group_col = "info_type_id"
    elif workload == "4WAY_KEYWORD":
        tables = ["cast_info", "movie_info", "movie_keyword", "movie_companies"]
        group_col = "keyword_id"
    elif workload == "4WAY_COMPANY":
        tables = ["cast_info", "movie_info", "movie_keyword", "movie_companies"]
        group_col = "company_id"
    else:
        raise ValueError(workload)

    if strategy == "SALTED":
        ci = salted_cast
        others = [replicate_salt(frames[t]) for t in tables[1:]]
        joined = ci
        for other in others:
            joined = joined.join(other, ["movie_id", "_salt"], "inner")
    else:
        inputs = [frames[t] for t in tables]
        if strategy == "REPARTITION":
            inputs = [x.repartition(PARTITIONS, "movie_id") for x in inputs]
        if strategy == "BROADCAST":
            joined = inputs[0]
            for right in inputs[1:]:
                joined = joined.join(F.broadcast(right), "movie_id", "inner")
        else:
            joined = inputs[0]
            for right in inputs[1:]:
                joined = joined.join(right, "movie_id", "inner")
    return joined.groupBy(group_col).agg(F.count(F.lit(1)).cast("long").alias("joined_rows"))


def run_pairwise_timer_recheck(spark):
    candidate_files = sorted(PACKAGE9_ROOT.glob("run_*/pairwise_heavy_key_candidates.csv"))
    if not candidate_files:
        print("Package 9 candidate CSV not found; pairwise timer recheck skipped.")
        return [], [], "SKIPPED_NO_PACKAGE9_CSV"
    candidate_path = candidate_files[-1]
    with candidate_path.open("r", newline="", encoding="utf-8-sig") as f:
        candidates = [r for r in csv.DictReader(f) if str(r.get("within_cap", "")).lower() == "true"]
    runs, summaries = [], []
    for cand in candidates:
        left_table, right_table = cand["left_table"], cand["right_table"]
        key = str(cand["movie_id"])
        left_path, right_path = DATA_ROOT / left_table, DATA_ROOT / right_table
        left = (spark.read.parquet(str(left_path)).select(F.col("movie_id").cast("string").alias("movie_id"))
                .filter(F.col("movie_id") == key)
                .withColumn("left_token", F.monotonically_increasing_id())
                .select("movie_id", "left_token").persist(StorageLevel.MEMORY_AND_DISK))
        right = (spark.read.parquet(str(right_path)).select(F.col("movie_id").cast("string").alias("movie_id"))
                 .filter(F.col("movie_id") == key)
                 .withColumn("right_token", F.monotonically_increasing_id())
                 .select("movie_id", "right_token").persist(StorageLevel.MEMORY_AND_DISK))
        lc, rc = left.count(), right.count()
        expected_rows = lc * rc
        if expected_rows > PER_KEY_CAP:
            left.unpersist(); right.unpersist()
            print(f"Skipping Package 9 timer recheck over cap: {left_table} x {right_table} -> {expected_rows}")
            continue
        if lc == 0 or rc == 0:
            left.unpersist(); right.unpersist()
            raise RuntimeError("Package 9 candidate failed exact recount")
        left_sum = int(left.agg(F.sum("left_token").alias("s")).first()["s"] or 0)
        right_sum = int(right.agg(F.sum("right_token").alias("s")).first()["s"] or 0)
        expected = {"join_rows": expected_rows,
                    "sum_left_tokens": left_sum * rc,
                    "sum_right_tokens": right_sum * lc}
        left_salted = left.withColumn("salt", F.pmod(F.xxhash64("left_token"), F.lit(SALT_BUCKETS)))
        right_rep = right.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(SALT_BUCKETS - 1))))
        default_df = left.alias("l").join(right.alias("r"), F.col("l.movie_id") == F.col("r.movie_id"), "inner")
        default_df = default_df.select(F.col("l.left_token").alias("left_token"), F.col("r.right_token").alias("right_token"))
        salted_df = left_salted.alias("l").join(right_rep.alias("r"),
            (F.col("l.movie_id") == F.col("r.movie_id")) & (F.col("l.salt") == F.col("r.salt")), "inner")
        salted_df = salted_df.select(F.col("l.left_token").alias("left_token"), F.col("r.right_token").alias("right_token"))
        for strategy, df in (("SPARK_DEFAULT_JOIN", default_df), (f"SALTED_JOIN_{SALT_BUCKETS}", salted_df)):
            times = []
            for run_type, run_no in [("WARMUP", 0)] + [("MEASURED", n) for n in range(1, MEASURED_RUNS + 1)]:
                start = time.perf_counter()
                result = df.agg(F.count(F.lit(1)).alias("join_rows"),
                                F.sum("left_token").cast("long").alias("sum_left_tokens"),
                                F.sum("right_token").cast("long").alias("sum_right_tokens")).first()
                elapsed = validate_elapsed(time.perf_counter() - start)
                observed = {"join_rows": int(result["join_rows"]),
                            "sum_left_tokens": int(result["sum_left_tokens"] or 0),
                            "sum_right_tokens": int(result["sum_right_tokens"] or 0)}
                if observed != expected:
                    raise RuntimeError(f"Package 9 pairwise recheck mismatch {left_table} x {right_table} {strategy}: {observed} != {expected}")
                if run_type == "MEASURED":
                    times.append(elapsed)
                runs.append({"left_table": left_table, "right_table": right_table, "movie_id": key,
                             "strategy": strategy, "run_type": run_type, "run_number": run_no,
                             "runtime_seconds": elapsed, "join_rows": observed["join_rows"],
                             "correctness": "PASS", "timer": "time.perf_counter"})
            med, q1, q3 = summarize_times(times)
            summaries.append({"left_table": left_table, "right_table": right_table, "movie_id": key,
                              "strategy": strategy, "measured_runs": MEASURED_RUNS,
                              "median_runtime_seconds": med, "q1_seconds": q1, "q3_seconds": q3,
                              "all_correct": True})
        left.unpersist(); right.unpersist()
    return runs, summaries, f"RERUN_USING_PERF_COUNTER_FROM:{candidate_path}"


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "physical_plans").mkdir(exist_ok=True)
    EVENT_DIR.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.appName("BD03_JOB_Multiway_Join_GroupBy_Package10")
             .config("spark.sql.shuffle.partitions", str(PARTITIONS))
             .config("spark.default.parallelism", str(PARTITIONS))
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.eventLog.enabled", "true")
             .config("spark.eventLog.dir", EVENT_DIR.as_uri())
             .config("spark.driver.memory", "2g")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    print("========== PACKAGE 10: JOB MULTIWAY JOIN + GROUP BY ==========")
    print("Spark:", spark.version)
    print("JOB root:", DATA_ROOT)
    print("Partitions:", PARTITIONS, "salt buckets:", SALT_BUCKETS)
    frames = {}
    try:
        ids = read_package2_ids()
        source = "PACKAGE2_SAFE_IDS"
        estimate_rows = []
        if len(ids) < 3:
            print("Package 2 safe-ID list unavailable/too short; recomputing exact safe IDs from per-key counts.")
            ids, estimate_rows = pick_ids_from_exact_counts(spark)
            source = "PACKAGE10_EXACT_CARDINALITY_SCAN"
        if len(ids) < 3:
            raise RuntimeError(f"Only {len(ids)} safe common movie IDs found; need at least 3")
        ids = ids[:MAX_IDS]
        print(f"Selected {len(ids)} safe movie IDs from {source}")
        frames, counts = load_bounded_tables(spark, ids)
        cardinality_rows, total3, total4 = estimate_workloads(ids, counts)
        write_csv(OUT / "selected_safe_movie_ids.csv", cardinality_rows)
        write_csv(OUT / "cardinality_estimates.csv", cardinality_rows)
        print(f"Estimated total 3-way rows={total3:,}; 4-way rows={total4:,}")

        # Materialize a stable row-level salt assignment once, outside timed workload runs.
        salted_cast = (frames["cast_info"]
            .withColumn("_salt", F.pmod(F.xxhash64(F.monotonically_increasing_id()), F.lit(SALT_BUCKETS)))
            .persist(StorageLevel.MEMORY_AND_DISK))
        salted_cast.count()

        workloads = ["3WAY_INFO_TYPE", "4WAY_KEYWORD", "4WAY_COMPANY"]
        run_rows, summary_rows, validation_rows = [], [], []
        for wi, workload in enumerate(workloads):
            print(f"\n--- {workload} ---")
            spark.conf.set("spark.sql.adaptive.enabled", "false")
            reference = normalize_group_rows(build_workload(frames, workload, "DEFAULT").collect())
            reference_checksum = stable_checksum(reference)
            reference_output_groups = len(reference)
            strategy_times = {s: [] for s in STRATEGIES}
            strategy_checksums = {}
            plans_written = set()
            for run_type, run_no in [("WARMUP", 0)] + [("MEASURED", n) for n in range(1, MEASURED_RUNS + 1)]:
                order = STRATEGIES if run_type == "WARMUP" else STRATEGIES[(run_no + wi) % len(STRATEGIES):] + STRATEGIES[:(run_no + wi) % len(STRATEGIES)]
                for strategy in order:
                    spark.conf.set("spark.sql.adaptive.enabled", "true" if strategy == "AQE" else "false")
                    query = build_workload(frames, workload, strategy, salted_cast=salted_cast)
                    if strategy not in plans_written:
                        plan = query._jdf.queryExecution().executedPlan().toString()
                        (OUT / "physical_plans" / f"{workload}__{strategy.lower()}.txt").write_text(plan, encoding="utf-8")
                        plans_written.add(strategy)
                    start = time.perf_counter()
                    result_rows = normalize_group_rows(query.collect())
                    elapsed = validate_elapsed(time.perf_counter() - start)
                    checksum = stable_checksum(result_rows)
                    correct = result_rows == reference and checksum == reference_checksum
                    if not correct:
                        raise RuntimeError(f"Exact grouped result mismatch: {workload}/{strategy}")
                    strategy_checksums[strategy] = checksum
                    if run_type == "MEASURED":
                        strategy_times[strategy].append(elapsed)
                    run_rows.append({"workload": workload, "strategy": strategy,
                                     "run_type": run_type, "run_number": run_no,
                                     "runtime_seconds": elapsed, "output_groups": len(result_rows),
                                     "output_checksum": checksum, "correctness": "PASS",
                                     "timer": "time.perf_counter"})
                    print(f"{strategy} {run_type} {run_no}: {elapsed:.4f}s groups={len(result_rows)} PASS")
            for strategy in STRATEGIES:
                med, q1, q3 = summarize_times(strategy_times[strategy])
                summary_rows.append({"workload": workload, "strategy": strategy,
                                     "measured_runs": MEASURED_RUNS,
                                     "median_runtime_seconds": med, "q1_seconds": q1,
                                     "q3_seconds": q3, "output_groups": reference_output_groups,
                                     "all_correct": True, "output_checksum": strategy_checksums[strategy]})
                validation_rows.append({"workload": workload, "strategy": strategy,
                                        "reference_groups": reference_output_groups,
                                        "candidate_groups": reference_output_groups,
                                        "reference_checksum": reference_checksum,
                                        "candidate_checksum": strategy_checksums[strategy],
                                        "mismatched_groups": 0, "correctness": "PASS"})

        # Re-run Package 9 bounded pairwise candidates using a monotonic high-resolution timer.
        pair_runs, pair_summaries, pair_status = run_pairwise_timer_recheck(spark)
        write_csv(OUT / "multiway_benchmark_runs.csv", run_rows)
        write_csv(OUT / "multiway_benchmark_summary.csv", summary_rows)
        write_csv(OUT / "multiway_correctness_validation.csv", validation_rows)
        write_csv(OUT / "package9_pairwise_timer_recheck_runs.csv", pair_runs)
        write_csv(OUT / "package9_pairwise_timer_recheck_summary.csv", pair_summaries)

        invalid_timer_rows = sum(1 for r in run_rows + pair_runs if float(r["runtime_seconds"]) <= 0)
        if invalid_timer_rows:
            raise RuntimeError(f"Invalid/nonpositive timer rows: {invalid_timer_rows}")
        summary = {
            "status": "PASS_JOB_MULTIWAY_JOIN_GROUPBY_BENCHMARK",
            "spark_version": spark.version,
            "selected_movie_ids": ids,
            "selected_id_source": source,
            "partitions": PARTITIONS,
            "salt_buckets": SALT_BUCKETS,
            "workloads": workloads,
            "multiway_strategies": STRATEGIES,
            "measured_runs_per_strategy_per_workload": MEASURED_RUNS,
            "warmups_per_strategy_per_workload": 1,
            "multiway_correctness_rows": len(validation_rows),
            "multiway_correctness_failures": 0,
            "estimated_total_3way_join_rows": total3,
            "estimated_total_4way_join_rows": total4,
            "package9_pairwise_timer_recheck_status": pair_status,
            "package9_pairwise_recheck_rows": len(pair_runs),
            "timer_source": "time.perf_counter (monotonic high-resolution timer)",
            "invalid_timer_rows": invalid_timer_rows,
            "joined_output_rows_collected": False,
            "collected_output": "Only grouped aggregate rows are collected for exact equality/checksum validation.",
            "scope_note": "Bounded real JOB 3-way and 4-way movie_id join chains followed by GROUP BY. RDD/PySpark prototype, not Catalyst/JVM integration or multi-node evidence.",
            "event_log_directory": str(EVENT_DIR),
            "generated_utc": datetime.now(timezone.utc).isoformat(),
        }
        (OUT / "package10_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        report = [
            "BD-03 Package 10 — JOB Multiway Join + GROUP BY Benchmark",
            f"Status: {summary['status']}", f"Spark: {spark.version}",
            f"Selected IDs: {len(ids)} ({source})", f"Total estimated 3-way rows: {total3}",
            f"Total estimated 4-way rows: {total4}",
            f"Multiway workloads: {', '.join(workloads)}", f"Correctness rows: {len(validation_rows)}; failures: 0",
            f"Package 9 pairwise timer recheck: {pair_status}; rows={len(pair_runs)}",
            "Timer: time.perf_counter; nonpositive durations rejected.",
            "Only grouped output rows are collected; raw multiway join output is not collected.",
            "Not a Catalyst rule or multi-node evaluation.",
        ]
        (OUT / "package10_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")
        print("========== PACKAGE 10 COMPLETE ==========")
        print(json.dumps(summary, indent=2))
    finally:
        for df in frames.values():
            try: df.unpersist()
            except Exception: pass
        try: salted_cast.unpersist()
        except Exception: pass
        spark.stop()


if __name__ == "__main__":
    salted_cast = None
    main()
