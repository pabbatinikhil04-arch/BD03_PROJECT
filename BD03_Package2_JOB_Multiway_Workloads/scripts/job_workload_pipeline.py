#!/usr/bin/env python3
"""Bounded JOB/IMDB multiway join + natural-skew aggregation benchmark.

This is a new controlled experiment. It does not overwrite previous JOB outputs.
It discovers a safe set of common movie_id values using cardinality estimates,
then benchmarks 3-way and 4-way SQL join chains followed by GROUP BY.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import os
import statistics
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel
from pyspark.sql.window import Window

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data" / "dataset" / "job-imdb" / "parquet_named"
OUTPUT_BASE = ROOT / "results" / "job_workload_completion_v1"
EVENT_BASE = ROOT / "logs" / "spark-events-local" / "job_workload_completion_v1"

TABLES = {
    "cast_info": {"attr": "person_id"},
    "movie_info": {"attr": "info_type_id"},
    "movie_keyword": {"attr": "keyword_id"},
    "movie_companies": {"attr": "company_id"},
}
PARTITIONS = int(os.environ.get("BD03_JOB_PARTITIONS", "10"))
CANDIDATE_LIMIT = int(os.environ.get("BD03_JOB_CANDIDATE_LIMIT", "2000"))
TARGET_IDS = int(os.environ.get("BD03_JOB_TARGET_IDS", "10"))
MAX_SINGLE_4WAY_ROWS = int(os.environ.get("BD03_JOB_MAX_SINGLE_4WAY_ROWS", "1000000"))
MAX_TOTAL_4WAY_ROWS = int(os.environ.get("BD03_JOB_MAX_TOTAL_4WAY_ROWS", "3000000"))
MEASURED_RUNS = 5

RUN_COLS = [
    "workload", "join_width", "group_by_column", "run_type", "run_number",
    "job_group_id", "elapsed_seconds", "output_groups", "joined_rows",
    "output_checksum", "selected_movie_ids", "estimated_join_rows",
    "timing_scope", "correctness_status",
]
VALID_COLS = [
    "workload", "join_width", "group_by_column", "reference_groups",
    "candidate_groups", "reference_joined_rows", "candidate_joined_rows",
    "reference_checksum", "candidate_checksum", "mismatches", "status",
]


def write_csv(path: Path, rows: list[dict], columns: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if columns is None:
        columns = list(rows[0]) if rows else []
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def resolve_col(df, requested: str) -> str:
    mapping = {c.lower(): c for c in df.columns}
    if requested.lower() not in mapping:
        raise RuntimeError(
            f"Required column '{requested}' not found. Available columns: {df.columns}"
        )
    return mapping[requested.lower()]


def checksum_rows(rows) -> tuple[str, int, int]:
    normalized = sorted((str(r[0]), int(r[1])) for r in rows)
    digest = hashlib.sha256()
    for key, count in normalized:
        digest.update(f"{key}\t{count}\n".encode("utf-8"))
    return digest.hexdigest(), len(normalized), sum(x[1] for x in normalized)


def rows_counter(rows) -> Counter:
    return Counter((str(r[0]), int(r[1])) for r in rows)


def load_projected_tables(spark):
    projected = {}
    for name, cfg in TABLES.items():
        path = DATA_DIR / name
        if not path.exists():
            raise FileNotFoundError(f"JOB table not found: {path}")
        source = spark.read.parquet(str(path))
        movie_col = resolve_col(source, "movie_id")
        attr_col = resolve_col(source, cfg["attr"])
        # Cast movie_id to string consistently across tables for safe matching.
        df = source.select(
            F.col(movie_col).cast("string").alias("movie_id"),
            F.col(attr_col).alias(cfg["attr"]),
        ).filter(F.col("movie_id").isNotNull())
        projected[name] = df
        print(f"Loaded schema {name}: movie_id + {cfg['attr']}")
    return projected


def choose_safe_ids(tables):
    print("Selecting common movie_id candidates and estimating join cardinalities...")
    ids = [tables[n].select("movie_id").distinct() for n in TABLES]
    common = ids[0]
    for other in ids[1:]:
        common = common.join(other, "movie_id", "inner")
    candidates = [r["movie_id"] for r in common.limit(CANDIDATE_LIMIT).collect()]
    if len(candidates) < 3:
        raise RuntimeError(
            f"Only {len(candidates)} common IDs found; cannot build bounded 3/4-way workload."
        )

    counts = {}
    candidate_set = set(candidates)
    for name, df in tables.items():
        mapping = {}
        for row in (
            df.filter(F.col("movie_id").isin(candidates))
              .groupBy("movie_id").count().collect()
        ):
            mapping[str(row["movie_id"])] = int(row["count"])
        counts[name] = mapping

    estimates = []
    for movie_id in candidate_set:
        ci = counts["cast_info"].get(movie_id, 0)
        mi = counts["movie_info"].get(movie_id, 0)
        mk = counts["movie_keyword"].get(movie_id, 0)
        mc = counts["movie_companies"].get(movie_id, 0)
        if min(ci, mi, mk, mc) <= 0:
            continue
        join3 = ci * mi * mk
        join4 = join3 * mc
        estimates.append({
            "movie_id": movie_id,
            "cast_info_rows": ci,
            "movie_info_rows": mi,
            "movie_keyword_rows": mk,
            "movie_companies_rows": mc,
            "estimated_3way_join_rows": join3,
            "estimated_4way_join_rows": join4,
            "shared_join_key_present_in_all_four_tables": True,
        })

    if len(estimates) < 3:
        raise RuntimeError("Fewer than three common IDs have counts in all four tables.")

    safe = [x for x in estimates if x["estimated_4way_join_rows"] <= MAX_SINGLE_4WAY_ROWS]
    if len(safe) < 3:
        raise RuntimeError(
            "Fewer than three IDs pass the per-ID cardinality guard. "
            f"Increase BD03_JOB_MAX_SINGLE_4WAY_ROWS only after reviewing the estimates."
        )

    # Include the strongest shared cast_info/movie_info key if it is safe,
    # then fill the set with the lowest-cost candidates under a total guard.
    safe_by_overlap = sorted(
        safe,
        key=lambda x: x["cast_info_rows"] * x["movie_info_rows"],
        reverse=True,
    )
    preferred = safe_by_overlap[0]
    remaining = sorted(
        [x for x in safe if x["movie_id"] != preferred["movie_id"]],
        key=lambda x: x["estimated_4way_join_rows"],
    )
    selected = [preferred]
    total = preferred["estimated_4way_join_rows"]
    for item in remaining:
        if len(selected) >= TARGET_IDS:
            break
        if total + item["estimated_4way_join_rows"] <= MAX_TOTAL_4WAY_ROWS:
            selected.append(item)
            total += item["estimated_4way_join_rows"]

    if len(selected) < 3:
        raise RuntimeError(
            f"Only {len(selected)} IDs fit total 4-way estimate cap {MAX_TOTAL_4WAY_ROWS}. "
            "Review cardinality estimates before increasing the cap."
        )
    selected.sort(key=lambda x: x["movie_id"])
    return selected, estimates


def make_sql(workload: str, views: dict[str, str]) -> str:
    if workload == "3WAY_INFO_TYPE":
        return f"""
            SELECT mi.info_type_id AS group_key, COUNT(*) AS joined_rows
            FROM {views['cast_info']} ci
            INNER JOIN {views['movie_info']} mi ON ci.movie_id = mi.movie_id
            INNER JOIN {views['movie_keyword']} mk ON mi.movie_id = mk.movie_id
            GROUP BY mi.info_type_id
        """
    if workload == "4WAY_KEYWORD":
        return f"""
            SELECT mk.keyword_id AS group_key, COUNT(*) AS joined_rows
            FROM {views['cast_info']} ci
            INNER JOIN {views['movie_info']} mi ON ci.movie_id = mi.movie_id
            INNER JOIN {views['movie_keyword']} mk ON mi.movie_id = mk.movie_id
            INNER JOIN {views['movie_companies']} mc ON mi.movie_id = mc.movie_id
            GROUP BY mk.keyword_id
        """
    if workload == "4WAY_COMPANY":
        return f"""
            SELECT mc.company_id AS group_key, COUNT(*) AS joined_rows
            FROM {views['cast_info']} ci
            INNER JOIN {views['movie_info']} mi ON ci.movie_id = mi.movie_id
            INNER JOIN {views['movie_keyword']} mk ON mi.movie_id = mk.movie_id
            INNER JOIN {views['movie_companies']} mc ON mi.movie_id = mc.movie_id
            GROUP BY mc.company_id
        """
    raise ValueError(workload)


def main():
    if not DATA_DIR.exists():
        raise FileNotFoundError(f"JOB parquet directory not found: {DATA_DIR}")
    run_id = datetime.now(timezone.utc).strftime("run_%Y%m%d_%H%M%S")
    out = OUTPUT_BASE / run_id
    out.mkdir(parents=True, exist_ok=False)
    event_dir = EVENT_BASE / run_id
    event_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BD03_JOB_Bounded_Multiway_GroupBy_V1")
        .master(os.environ.get("BD03_SPARK_MASTER", "local[4]"))
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", str(PARTITIONS))
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", event_dir.resolve().as_uri())
        .config("spark.eventLog.compress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    run_rows, validation_rows, distribution_rows = [], [], []
    try:
        print("========== JOB/IMDB WORKLOAD PIPELINE ==========")
        print("Spark:", spark.version)
        print("Dataset:", DATA_DIR)
        print("Partitions:", PARTITIONS)
        print("Candidate limit:", CANDIDATE_LIMIT)
        print("Per-ID 4-way guard:", MAX_SINGLE_4WAY_ROWS)
        print("Total 4-way guard:", MAX_TOTAL_4WAY_ROWS)
        print("Warm-up + measured:", 1, "+", MEASURED_RUNS)

        tables = load_projected_tables(spark)
        selected, estimates = choose_safe_ids(tables)
        ids = [x["movie_id"] for x in selected]
        total_estimated_4way = sum(x["estimated_4way_join_rows"] for x in selected)
        total_estimated_3way = sum(x["estimated_3way_join_rows"] for x in selected)

        write_csv(out / "candidate_cardinality_estimates.csv", estimates)
        write_csv(out / "selected_safe_movie_ids.csv", selected)

        print("Selected IDs:", len(ids))
        print("Estimated 3-way rows:", total_estimated_3way)
        print("Estimated 4-way rows:", total_estimated_4way)

        # Restrict to the selected IDs and cache the narrow inputs. Source scan,
        # candidate selection and cache materialization are outside query timing.
        base_views, alt_views = {}, {}
        for name, df in tables.items():
            filtered = df.filter(F.col("movie_id").isin(ids)).persist(StorageLevel.MEMORY_AND_DISK)
            set_group = f"bd03.job.{run_id}.cache.{name}"
            spark.sparkContext.setJobGroup(set_group, f"Cache bounded JOB input {name}")
            count_rows = filtered.count()
            if count_rows <= 0:
                raise RuntimeError(f"Selected IDs produced zero rows for {name}")
            view = f"{name}_bounded"
            filtered.createOrReplaceTempView(view)
            base_views[name] = view
            alt = filtered.repartition(PARTITIONS, "movie_id")
            alt_view = f"{name}_repartitioned"
            alt.createOrReplaceTempView(alt_view)
            alt_views[name] = alt_view
            print(f"Materialized {name}: {count_rows} rows")

        workloads = [
            ("3WAY_INFO_TYPE", 3, "info_type_id", base_views, alt_views),
            ("4WAY_KEYWORD", 4, "keyword_id", base_views, alt_views),
            ("4WAY_COMPANY", 4, "company_id", base_views, alt_views),
        ]

        for workload, width, group_col, views, alt in workloads:
            print(f"\n--- {workload} ---")
            sql = make_sql(workload, views)
            alt_sql = make_sql(workload, alt)
            plan = spark.sql(sql)
            plan_text = plan._jdf.queryExecution().executedPlan().toString()
            plan_path = out / "physical_plans" / f"{workload}.txt"
            plan_path.parent.mkdir(parents=True, exist_ok=True)
            plan_path.write_text(plan_text, encoding="utf-8")
            (out / f"{workload}.sql").write_text(sql.strip() + ";\n", encoding="utf-8")

            ref_rows = spark.sql(sql).collect()
            alt_rows = spark.sql(alt_sql).collect()
            ref_counter, alt_counter = rows_counter(ref_rows), rows_counter(alt_rows)
            mismatches = sum((ref_counter - alt_counter).values()) + sum((alt_counter - ref_counter).values())
            ref_checksum, ref_groups, ref_joined = checksum_rows(ref_rows)
            alt_checksum, _, _ = checksum_rows(alt_rows)
            status = "PASS" if mismatches == 0 and ref_checksum == alt_checksum else "FAIL"
            validation_rows.append({
                "workload": workload,
                "join_width": width,
                "group_by_column": group_col,
                "reference_groups": ref_groups,
                "candidate_groups": len(alt_rows),
                "reference_joined_rows": ref_joined,
                "candidate_joined_rows": sum(int(r[1]) for r in alt_rows),
                "reference_checksum": ref_checksum,
                "candidate_checksum": alt_checksum,
                "mismatches": mismatches,
                "status": status,
            })
            if status != "PASS":
                raise RuntimeError(f"Correctness validation failed for {workload}")

            # Save the full grouped result distribution (small aggregate output).
            for row in sorted(ref_rows, key=lambda r: int(r[1]), reverse=True):
                distribution_rows.append({
                    "workload": workload,
                    "group_by_column": group_col,
                    "group_key": str(row[0]),
                    "joined_rows": int(row[1]),
                })

            timings = []
            for run_type, run_number in [("WARMUP", 0)] + [("MEASURED", i) for i in range(1, MEASURED_RUNS + 1)]:
                gid = f"bd03.job.{run_id}.{workload}.{run_type.lower()}.{run_number}"
                spark.sparkContext.setJobGroup(gid, f"{run_type} {workload}", interruptOnCancel=True)
                start = time.perf_counter()
                rows = spark.sql(sql).collect()
                elapsed = time.perf_counter() - start
                checksum, groups, joined_rows = checksum_rows(rows)
                if checksum != ref_checksum:
                    raise RuntimeError(f"Run checksum mismatch in {workload}, {run_type} {run_number}")
                run_rows.append({
                    "workload": workload,
                    "join_width": width,
                    "group_by_column": group_col,
                    "run_type": run_type,
                    "run_number": run_number,
                    "job_group_id": gid,
                    "elapsed_seconds": round(elapsed, 8),
                    "output_groups": groups,
                    "joined_rows": joined_rows,
                    "output_checksum": checksum,
                    "selected_movie_ids": ";".join(ids),
                    "estimated_join_rows": total_estimated_3way if width == 3 else total_estimated_4way,
                    "timing_scope": "bounded_join_and_groupby_on_cached_inputs; source_scan_and_cache_excluded",
                    "correctness_status": "PASS",
                })
                if run_type == "MEASURED":
                    timings.append(elapsed)
                print(run_type, run_number, "seconds", round(elapsed, 5), "groups", groups)

            print("Median:", round(statistics.median(timings), 6), "seconds")

        # Full-table natural-skew profiles. These are separate profiling
        # workloads and are not mixed into the bounded join timing results.
        natural_profile_rows = []
        natural_top_rows = []
        for table_name, attr in [
            ("movie_info", "info_type_id"),
            ("movie_keyword", "keyword_id"),
            ("movie_companies", "company_id"),
        ]:
            print(f"\n--- FULL-TABLE NATURAL SKEW PROFILE: {table_name}.{attr} ---")
            freq = tables[table_name].groupBy(attr).count().persist(StorageLevel.MEMORY_AND_DISK)
            stats = freq.agg(
                F.count(F.lit(1)).alias("distinct_keys"),
                F.sum("count").alias("input_rows"),
                F.max("count").alias("max_frequency"),
                F.avg("count").alias("mean_frequency"),
                F.sum(F.col("count") * F.col("count")).alias("sum_squared_frequency"),
            ).first()
            nrows = int(stats["input_rows"] or 0)
            hhi = (float(stats["sum_squared_frequency"] or 0) / (nrows * nrows)) if nrows else 0.0
            natural_profile_rows.append({
                "table": table_name,
                "group_by_column": attr,
                "input_rows": nrows,
                "distinct_keys": int(stats["distinct_keys"] or 0),
                "max_frequency": int(stats["max_frequency"] or 0),
                "mean_frequency": float(stats["mean_frequency"] or 0),
                "top1_share": (float(stats["max_frequency"] or 0) / nrows) if nrows else 0.0,
                "hhi": hhi,
            })
            for r in freq.orderBy(F.desc("count")).limit(20).collect():
                natural_top_rows.append({
                    "table": table_name,
                    "group_by_column": attr,
                    "group_key": str(r[attr]),
                    "frequency": int(r["count"]),
                })
            freq.unpersist(blocking=True)

        write_csv(out / "job_natural_skew_profiles.csv", natural_profile_rows)
        write_csv(out / "job_natural_skew_top_keys.csv", natural_top_rows)

        # Explicit shared-heavy-key case: take the most frequent keyword_id
        # from movie_keyword, then construct bounded disjoint left/right
        # samples containing that same key on both sides of an equijoin.
        # This avoids executing the unbounded full-frequency self-join.
        print("\n--- BOUNDED SHARED HEAVY KEY JOIN: movie_keyword.keyword_id ---")
        top_keyword = (
            tables["movie_keyword"].groupBy("keyword_id").count()
            .orderBy(F.desc("count"), F.asc("keyword_id"))
            .first()
        )
        if top_keyword is None:
            raise RuntimeError("Unable to identify a shared heavy keyword_id")
        heavy_keyword_value = top_keyword["keyword_id"]
        heavy_keyword_frequency = int(top_keyword["count"])
        heavy_subset = (
            tables["movie_keyword"]
            .filter(F.col("keyword_id") == F.lit(heavy_keyword_value))
            .select("movie_id", "keyword_id")
            .withColumn("_rn", F.row_number().over(Window.orderBy(F.asc("movie_id"))))
            .filter(F.col("_rn") <= 1000)
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        bounded_heavy_rows = heavy_subset.count()
        if bounded_heavy_rows < 1000:
            raise RuntimeError(
                f"Top keyword has only {bounded_heavy_rows} available rows; "
                "cannot make two disjoint 500-row sides."
            )
        left_kw = heavy_subset.filter(F.col("_rn") <= 500).select("movie_id", "keyword_id")
        right_kw = heavy_subset.filter((F.col("_rn") > 500) & (F.col("_rn") <= 1000)).select("movie_id", "keyword_id")

        def heavy_join_result(left_df, right_df):
            return (
                left_df.alias("l")
                .join(right_df.alias("r"), F.col("l.keyword_id") == F.col("r.keyword_id"), "inner")
                .groupBy(F.col("l.keyword_id").alias("group_key"))
                .agg(F.count(F.lit(1)).alias("joined_rows"))
            )

        heavy_ref_rows = heavy_join_result(left_kw, right_kw).collect()
        heavy_ref_counter = rows_counter(heavy_ref_rows)
        heavy_checksum, heavy_groups, heavy_joined_rows = checksum_rows(heavy_ref_rows)
        heavy_alt_rows = heavy_join_result(
            left_kw.repartition(PARTITIONS, "keyword_id"),
            right_kw.repartition(PARTITIONS, "keyword_id"),
        ).collect()
        heavy_alt_counter = rows_counter(heavy_alt_rows)
        heavy_mismatches = sum((heavy_ref_counter - heavy_alt_counter).values()) + sum((heavy_alt_counter - heavy_ref_counter).values())
        heavy_alt_checksum, _, _ = checksum_rows(heavy_alt_rows)
        if heavy_mismatches or heavy_checksum != heavy_alt_checksum:
            raise RuntimeError("Shared-heavy-key join correctness validation failed")
        validation_rows.append({
            "workload": "SHARED_HEAVY_KEY_KEYWORD_SELF_JOIN",
            "join_width": 2,
            "group_by_column": "keyword_id",
            "reference_groups": heavy_groups,
            "candidate_groups": len(heavy_alt_rows),
            "reference_joined_rows": heavy_joined_rows,
            "candidate_joined_rows": sum(int(r[1]) for r in heavy_alt_rows),
            "reference_checksum": heavy_checksum,
            "candidate_checksum": heavy_alt_checksum,
            "mismatches": heavy_mismatches,
            "status": "PASS",
        })
        distribution_rows.append({
            "workload": "SHARED_HEAVY_KEY_KEYWORD_SELF_JOIN",
            "group_by_column": "keyword_id",
            "group_key": str(heavy_alt_rows[0]["group_key"]),
            "joined_rows": int(heavy_alt_rows[0]["joined_rows"]),
        })
        heavy_sql = (
            "SELECT l.keyword_id AS group_key, COUNT(*) AS joined_rows "
            "FROM heavy_keyword_left l INNER JOIN heavy_keyword_right r "
            "ON l.keyword_id = r.keyword_id GROUP BY l.keyword_id"
        )
        (out / "SHARED_HEAVY_KEY_KEYWORD_SELF_JOIN.sql").write_text(heavy_sql + ";\n", encoding="utf-8")
        heavy_plan = heavy_join_result(left_kw, right_kw)._jdf.queryExecution().executedPlan().toString()
        plan_path = out / "physical_plans" / "SHARED_HEAVY_KEY_KEYWORD_SELF_JOIN.txt"
        plan_path.parent.mkdir(parents=True, exist_ok=True)
        plan_path.write_text(heavy_plan, encoding="utf-8")

        heavy_times = []
        for run_type, run_number in [("WARMUP", 0)] + [("MEASURED", i) for i in range(1, MEASURED_RUNS + 1)]:
            gid = f"bd03.job.{run_id}.SHARED_HEAVY_KEY_KEYWORD_SELF_JOIN.{run_type.lower()}.{run_number}"
            spark.sparkContext.setJobGroup(gid, f"{run_type} bounded shared heavy-key join", interruptOnCancel=True)
            start = time.perf_counter()
            rows = heavy_join_result(left_kw, right_kw).collect()
            elapsed = time.perf_counter() - start
            checksum, groups, joined_rows = checksum_rows(rows)
            if checksum != heavy_checksum:
                raise RuntimeError("Shared-heavy-key timed run checksum mismatch")
            run_rows.append({
                "workload": "SHARED_HEAVY_KEY_KEYWORD_SELF_JOIN",
                "join_width": 2,
                "group_by_column": "keyword_id",
                "run_type": run_type,
                "run_number": run_number,
                "job_group_id": gid,
                "elapsed_seconds": round(elapsed, 8),
                "output_groups": groups,
                "joined_rows": joined_rows,
                "output_checksum": checksum,
                "selected_movie_ids": "NOT_APPLICABLE",
                "estimated_join_rows": 250000,
                "timing_scope": "bounded_500_by_500_shared_heavy_keyword_join_on_cached_inputs",
                "correctness_status": "PASS",
            })
            if run_type == "MEASURED":
                heavy_times.append(elapsed)
            print(run_type, run_number, "seconds", round(elapsed, 5), "groups", groups)
        heavy_subset.unpersist(blocking=True)

        write_csv(out / "job_workload_runs.csv", run_rows, RUN_COLS)
        write_csv(out / "job_workload_correctness.csv", validation_rows, VALID_COLS)
        write_csv(out / "job_aggregation_group_distributions.csv", distribution_rows)

        summary = []
        for workload, width, group_col, _, _ in workloads:
            vals = [float(r["elapsed_seconds"]) for r in run_rows if r["workload"] == workload and r["run_type"] == "MEASURED"]
            summary.append({
                "workload": workload,
                "join_width": width,
                "group_by_column": group_col,
                "measured_runs": len(vals),
                "median_seconds": statistics.median(vals),
                "q1_seconds": statistics.quantiles(vals, n=4, method="inclusive")[0],
                "q3_seconds": statistics.quantiles(vals, n=4, method="inclusive")[2],
                "correctness": "PASS",
            })
        summary.append({
            "workload": "SHARED_HEAVY_KEY_KEYWORD_SELF_JOIN",
            "join_width": 2,
            "group_by_column": "keyword_id",
            "measured_runs": len(heavy_times),
            "median_seconds": statistics.median(heavy_times),
            "q1_seconds": statistics.quantiles(heavy_times, n=4, method="inclusive")[0],
            "q3_seconds": statistics.quantiles(heavy_times, n=4, method="inclusive")[2],
            "correctness": "PASS",
        })
        write_csv(out / "job_workload_summary.csv", summary)

        report = [
            "BD-03 JOB/IMDB BOUNDED MULTIWAY JOIN + GROUP BY REPORT",
            f"Generated UTC: {datetime.now(timezone.utc).isoformat()}",
            f"Spark version: {spark.version}",
            f"Dataset directory: {DATA_DIR}",
            f"Selected common movie IDs: {len(ids)}",
            f"Selected IDs: {', '.join(ids)}",
            f"Estimated 3-way intermediate rows: {total_estimated_3way}",
            f"Estimated 4-way intermediate rows: {total_estimated_4way}",
            f"Top shared keyword_id: {heavy_keyword_value} (full-table frequency={heavy_keyword_frequency})",
            f"Bounded shared-heavy-key join rows: {heavy_joined_rows} (500 rows on each side; no unbounded self-join executed)",
            f"Natural-skew profiles completed: {len(natural_profile_rows)} full-table group-by profiles",
            f"Per-ID 4-way estimate guard: {MAX_SINGLE_4WAY_ROWS}",
            f"Total 4-way estimate guard: {MAX_TOTAL_4WAY_ROWS}",
            "",
            "WORKLOAD RESULTS",
        ]
        for row in summary:
            report.append(
                f"{row['workload']}: median={row['median_seconds']:.6f}s; "
                f"IQR=[{row['q1_seconds']:.6f}, {row['q3_seconds']:.6f}]; "
                f"runs={row['measured_runs']}; correctness={row['correctness']}"
            )
        report += [
            "",
            "LIMITATIONS",
            "1. These are bounded JOB/IMDB join-plus-aggregation workloads, not full JOB benchmark coverage.",
            "2. The join key movie_id is known from prior profiling to be relatively weakly skewed; do not claim it is a strongly skewed natural join key.",
            "3. Full-table natural aggregation skew is profiled through info_type_id, keyword_id and company_id.",
            "4. A separate bounded movie_keyword self-join places the same top keyword_id on both sides; 500 rows per side are used to avoid an unbounded join.",
            "5. The selected common movie_id values occur in all four input tables; the script reports their per-table frequencies.",
            "5. Timing excludes source scans, candidate discovery and cache materialization.",
            "6. This package does not replace the separate per-key selector benchmark or BPAG-R paper reproduction.",
            "7. Single-machine WSL results do not establish multi-node scalability.",
            "",
            "CORRECTNESS",
            f"Workloads validated: {len(validation_rows)}",
            f"Validation failures: {sum(r['status'] != 'PASS' for r in validation_rows)}",
            "FINAL STATUS: PASS" if all(r["status"] == "PASS" for r in validation_rows) else "FINAL STATUS: FAIL",
        ]
        (out / "job_workload_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")

        manifest = {
            "generated_utc": datetime.now(timezone.utc).isoformat(),
            "project_root": str(ROOT),
            "spark_version": spark.version,
            "output_dir": str(out),
            "selected_movie_ids": ids,
            "candidate_ids_inspected": len(estimates),
            "workloads": [r["workload"] for r in summary],
            "measured_runs": len([r for r in run_rows if r["run_type"] == "MEASURED"]),
            "correctness_failures": sum(r["status"] != "PASS" for r in validation_rows),
            "estimated_3way_join_rows": total_estimated_3way,
            "estimated_4way_join_rows": total_estimated_4way,
            "limits": {
                "max_single_4way_rows": MAX_SINGLE_4WAY_ROWS,
                "max_total_4way_rows": MAX_TOTAL_4WAY_ROWS,
            },
        }
        (out / "job_workload_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        OUTPUT_BASE.mkdir(parents=True, exist_ok=True)
        (OUTPUT_BASE / "latest_run.txt").write_text(str(out) + "\n", encoding="utf-8")

        print("\n========== JOB WORKLOAD PIPELINE COMPLETE ==========")
        print("Workloads:", len(summary))
        print("Measured runs:", len([r for r in run_rows if r["run_type"] == "MEASURED"]))
        print("Correctness validations:", len(validation_rows))
        print("Output:", out)
        print("Report:", out / "job_workload_report.txt")
        print("PASS: bounded JOB workloads completed with exact result checks.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
