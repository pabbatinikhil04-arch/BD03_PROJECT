#!/usr/bin/env python3
"""Exact JOB movie_id frequency and pairwise join-overlap audit (Spark 3.5)."""
from __future__ import annotations

import csv
import json
import math
import os
from datetime import datetime, timezone
from itertools import combinations
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = PROJECT_ROOT / "data" / "dataset" / "job-imdb" / "parquet_named"
OUTPUT_ROOT = PROJECT_ROOT / "results" / "job_join_key_overlap_audit_v1"
EVENT_ROOT = PROJECT_ROOT / "logs" / "spark-events-local" / "job_join_key_overlap_audit_v1"
TABLES = {
    "cast_info": "person_id",
    "movie_info": "info_type_id",
    "movie_keyword": "keyword_id",
    "movie_companies": "company_id",
}


def write_csv(path: Path, rows: list[dict], fieldnames: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if fieldnames is None:
        fieldnames = list(rows[0].keys()) if rows else []
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def safe_float(value):
    return float(value) if value is not None else None


def main() -> None:
    for table in TABLES:
        p = DATA_ROOT / table
        if not p.is_dir():
            raise FileNotFoundError(f"JOB Parquet table directory not found: {p}")

    run_id = datetime.now().strftime("run_%Y%m%d_%H%M%S")
    out = OUTPUT_ROOT / run_id
    event_dir = EVENT_ROOT / run_id
    out.mkdir(parents=True, exist_ok=False)
    event_dir.mkdir(parents=True, exist_ok=True)

    row_cap = int(os.environ.get("BD03_JOIN_ROW_CAP", "1000000"))
    top_n = int(os.environ.get("BD03_TOP_CANDIDATES", "1000"))
    if row_cap <= 0 or top_n <= 0:
        raise ValueError("BD03_JOIN_ROW_CAP and BD03_TOP_CANDIDATES must be positive")

    spark = (
        SparkSession.builder.appName("BD03_JOB_Join_Key_Overlap_Audit_Package8")
        .master("local[4]")
        .config("spark.sql.shuffle.partitions", os.environ.get("BD03_SHUFFLE_PARTITIONS", "36"))
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", event_dir.resolve().as_uri())
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    frequencies = {}
    profiles = []
    pair_summaries = []
    heavy_candidate_rows = []
    top_pair_rows = []

    try:
        print("========== PACKAGE 8: JOB JOIN-KEY OVERLAP AUDIT ==========")
        print("Spark:", spark.version)
        print("Dataset:", DATA_ROOT)
        print("Single-key estimated join row cap:", row_cap)
        print("Candidate rows per pair:", top_n)

        for table, payload_col in TABLES.items():
            source = spark.read.parquet(str(DATA_ROOT / table))
            cols = {c.lower(): c for c in source.columns}
            if "movie_id" not in cols:
                raise ValueError(f"{table} has no movie_id column. Available: {source.columns}")
            if payload_col.lower() not in cols:
                raise ValueError(f"{table} has no expected {payload_col} column. Available: {source.columns}")

            narrow = source.select(F.col(cols["movie_id"]).cast("string").alias("movie_id")) \
                           .filter(F.col("movie_id").isNotNull())
            row_count = narrow.count()
            freq = narrow.groupBy("movie_id").count().withColumnRenamed("count", "frequency") \
                         .persist(StorageLevel.MEMORY_AND_DISK)
            distinct_ids = freq.count()
            q = freq.approxQuantile("frequency", [0.50, 0.95, 0.99], 0.01)
            max_freq = freq.agg(F.max("frequency")).first()[0]
            mean_freq = row_count / distinct_ids if distinct_ids else 0.0
            p50 = q[0] if q else None
            p95 = q[1] if q else None
            p99 = q[2] if q else None
            cutoff = int(max(1, math.ceil(p99 if p99 is not None else max_freq or 1)))
            heavy_count = freq.filter(F.col("frequency") >= cutoff).count()

            profiles.append({
                "table": table,
                "row_count": int(row_count),
                "distinct_movie_ids": int(distinct_ids),
                "mean_frequency": float(mean_freq),
                "median_frequency_approx": safe_float(p50),
                "p95_frequency_approx": safe_float(p95),
                "p99_frequency_approx": safe_float(p99),
                "max_frequency": int(max_freq or 0),
                "heavy_cutoff_p99_inclusive": cutoff,
                "heavy_movie_id_count": int(heavy_count),
            })
            frequencies[table] = (freq, cutoff)
            top = freq.orderBy(F.desc("frequency"), F.asc("movie_id")).limit(top_n).collect()
            for rank, r in enumerate(top, 1):
                top_pair_rows.append({
                    "record_type": "TABLE_TOP_MOVIE_ID",
                    "left_table": table,
                    "right_table": "",
                    "rank": rank,
                    "movie_id": r["movie_id"],
                    "left_frequency": int(r["frequency"]),
                    "right_frequency": "",
                    "estimated_pair_join_rows": "",
                    "heavy_on_both_sides": "",
                    "within_row_cap": "",
                })
            print(f"Profiled {table}: rows={row_count:,}, distinct movie_id={distinct_ids:,}, p99={p99}, max={max_freq}")

        table_names = list(TABLES)
        for left_name, right_name in combinations(table_names, 2):
            left_freq, left_cutoff = frequencies[left_name]
            right_freq, right_cutoff = frequencies[right_name]
            joined = (
                left_freq.alias("l")
                .join(right_freq.alias("r"), F.col("l.movie_id") == F.col("r.movie_id"), "inner")
                .select(
                    F.col("l.movie_id").alias("movie_id"),
                    F.col("l.frequency").cast("long").alias("left_frequency"),
                    F.col("r.frequency").cast("long").alias("right_frequency"),
                )
                .withColumn("estimated_pair_join_rows", F.col("left_frequency").cast("double") * F.col("right_frequency").cast("double"))
                .withColumn("heavy_left", F.col("left_frequency") >= F.lit(left_cutoff))
                .withColumn("heavy_right", F.col("right_frequency") >= F.lit(right_cutoff))
                .withColumn("heavy_on_both_sides", F.col("heavy_left") & F.col("heavy_right"))
                .withColumn("within_row_cap", F.col("estimated_pair_join_rows") <= F.lit(float(row_cap)))
            )
            agg = joined.agg(
                F.count(F.lit(1)).alias("shared_movie_ids"),
                F.sum("estimated_pair_join_rows").alias("estimated_pair_join_rows_total"),
                F.sum(F.col("heavy_left").cast("long")).alias("shared_keys_heavy_left"),
                F.sum(F.col("heavy_right").cast("long")).alias("shared_keys_heavy_right"),
                F.sum(F.col("heavy_on_both_sides").cast("long")).alias("shared_keys_heavy_both"),
                F.sum((F.col("heavy_on_both_sides") & F.col("within_row_cap")).cast("long")).alias("heavy_both_within_row_cap"),
                F.max("estimated_pair_join_rows").alias("max_single_key_pair_rows"),
            ).first()

            pair_summaries.append({
                "left_table": left_name,
                "right_table": right_name,
                "join_key": "movie_id",
                "shared_movie_ids": int(agg["shared_movie_ids"] or 0),
                "estimated_pair_join_rows_total": float(agg["estimated_pair_join_rows_total"] or 0.0),
                "left_heavy_cutoff_p99": int(left_cutoff),
                "right_heavy_cutoff_p99": int(right_cutoff),
                "shared_keys_heavy_left": int(agg["shared_keys_heavy_left"] or 0),
                "shared_keys_heavy_right": int(agg["shared_keys_heavy_right"] or 0),
                "shared_keys_heavy_both": int(agg["shared_keys_heavy_both"] or 0),
                "heavy_both_within_row_cap": int(agg["heavy_both_within_row_cap"] or 0),
                "max_single_key_pair_rows": float(agg["max_single_key_pair_rows"] or 0.0),
                "raw_join_executed": False,
            })

            candidates = joined.filter(F.col("heavy_on_both_sides") & F.col("within_row_cap")) \
                               .orderBy(F.desc("estimated_pair_join_rows"), F.asc("movie_id")) \
                               .limit(top_n).collect()
            for rank, r in enumerate(candidates, 1):
                heavy_candidate_rows.append({
                    "left_table": left_name,
                    "right_table": right_name,
                    "join_key": "movie_id",
                    "rank": rank,
                    "movie_id": r["movie_id"],
                    "left_frequency": int(r["left_frequency"]),
                    "right_frequency": int(r["right_frequency"]),
                    "estimated_pair_join_rows": float(r["estimated_pair_join_rows"]),
                    "row_cap": row_cap,
                })

            pair_top = joined.orderBy(F.desc("estimated_pair_join_rows"), F.asc("movie_id")).limit(min(100, top_n)).collect()
            for rank, r in enumerate(pair_top, 1):
                top_pair_rows.append({
                    "record_type": "PAIRWISE_JOIN_TOP_KEY",
                    "left_table": left_name,
                    "right_table": right_name,
                    "rank": rank,
                    "movie_id": r["movie_id"],
                    "left_frequency": int(r["left_frequency"]),
                    "right_frequency": int(r["right_frequency"]),
                    "estimated_pair_join_rows": float(r["estimated_pair_join_rows"]),
                    "heavy_on_both_sides": bool(r["heavy_on_both_sides"]),
                    "within_row_cap": bool(r["within_row_cap"]),
                })
            print(f"Pair {left_name} × {right_name}: shared={agg['shared_movie_ids']:,}, heavy-both={agg['shared_keys_heavy_both']}, safe candidates={agg['heavy_both_within_row_cap']}")

        write_csv(out / "table_frequency_profile.csv", profiles)
        write_csv(out / "pairwise_join_overlap_summary.csv", pair_summaries)
        write_csv(out / "shared_heavy_key_candidates.csv", heavy_candidate_rows,
                  ["left_table", "right_table", "join_key", "rank", "movie_id", "left_frequency", "right_frequency", "estimated_pair_join_rows", "row_cap"])
        write_csv(out / "top_pairwise_join_keys.csv", top_pair_rows,
                  ["record_type", "left_table", "right_table", "rank", "movie_id", "left_frequency", "right_frequency", "estimated_pair_join_rows", "heavy_on_both_sides", "within_row_cap"])

        candidate_pairs = sum(1 for x in pair_summaries if x["heavy_both_within_row_cap"] > 0)
        summary = {
            "status": "PASS_PROFILE_AND_CARDINALITY_AUDIT",
            "spark_version": spark.version,
            "tables_profiled": table_names,
            "pairwise_comparisons": len(pair_summaries),
            "row_cap_per_heavy_key": row_cap,
            "top_candidates_per_pair": top_n,
            "tables_with_exact_frequency_profiles": len(profiles),
            "candidate_pairs_with_shared_heavy_keys_within_cap": candidate_pairs,
            "shared_heavy_key_candidate_rows": len(heavy_candidate_rows),
            "raw_join_executed": False,
            "event_log_directory": str(event_dir),
            "interpretation": "Profiling and exact frequency-product cardinality estimates only. No raw join was materialized; a heavy-key join benchmark requires a safe candidate and separate query correctness validation.",
        }
        (out / "package8_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        print("========== PACKAGE 8 COMPLETE ==========")
        print(json.dumps(summary, indent=2))
        print("Output:", out)
    finally:
        for freq, _ in frequencies.values():
            freq.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
