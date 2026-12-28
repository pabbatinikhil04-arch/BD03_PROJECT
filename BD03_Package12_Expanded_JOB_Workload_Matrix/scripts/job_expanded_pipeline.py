from __future__ import annotations

import csv
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

from package12_core import (normalize_group_rows, safe_product, select_stratified_cohorts,
                             stable_checksum, summarize_times, validate_elapsed, workload_specs)

PROJECT_ROOT = Path(os.environ["BD03_PROJECT_ROOT"]).resolve()
DATA_ROOT = PROJECT_ROOT / "data/dataset/job-imdb/parquet_named"
OUT = Path(os.environ["BD03_PACKAGE12_OUT"]).resolve()
EVENT_DIR = Path(os.environ["BD03_PACKAGE12_EVENT_DIR"]).resolve()
PARTITIONS = int(os.environ.get("BD03_PACKAGE12_PARTITIONS", "36"))
SALT_BUCKETS = int(os.environ.get("BD03_PACKAGE12_SALT_BUCKETS", "8"))
COHORT_SIZE = int(os.environ.get("BD03_PACKAGE12_COHORT_SIZE", "8"))
PER_KEY_CAP = int(os.environ.get("BD03_PACKAGE12_PER_KEY_CAP", "1000000"))
TOTAL_CAP = int(os.environ.get("BD03_PACKAGE12_TOTAL_CAP", "3000000"))
SAMPLE_LIMIT = int(os.environ.get("BD03_PACKAGE12_SAMPLE_LIMIT", "6000"))
MEASURED_RUNS = 5
STRATEGIES = ["DEFAULT", "AQE", "BROADCAST", "REPARTITION", "SALTED"]
TABLE_ATTRS = {
    "cast_info": "person_id",
    "movie_info": "info_type_id",
    "movie_keyword": "keyword_id",
    "movie_companies": "company_id",
}


def write_csv(path: Path, rows: list[dict], fields: list[str] | None = None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if fields is None:
        fields = list(rows[0].keys()) if rows else []
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def build_candidate_sample(spark):
    counts = {}
    for table in TABLE_ATTRS:
        path = DATA_ROOT / table
        if not path.is_dir():
            raise FileNotFoundError(f"Missing JOB Parquet directory: {path}")
        base = (spark.read.parquet(str(path))
                .select(F.col("movie_id").cast("string").alias("movie_id"))
                .filter(F.col("movie_id").isNotNull()))
        counts[table] = (base.groupBy("movie_id").count()
                         .withColumnRenamed("count", f"{table}_rows"))
    joined = counts["cast_info"]
    for table in ("movie_info", "movie_keyword", "movie_companies"):
        joined = joined.join(counts[table], "movie_id", "inner")
    ci = F.col("cast_info_rows").cast("double")
    mi = F.col("movie_info_rows").cast("double")
    mk = F.col("movie_keyword_rows").cast("double")
    mc = F.col("movie_companies_rows").cast("double")
    joined = (joined
        .withColumn("estimated_3way_keyword_rows", ci * mi * mk)
        .withColumn("estimated_3way_company_rows", ci * mi * mc)
        .withColumn("estimated_4way_rows", ci * mi * mk * mc)
        .filter((F.col("estimated_4way_rows") > 0) &
                (F.col("estimated_4way_rows") <= F.lit(PER_KEY_CAP))))
    # Deterministic hash sample avoids collecting the full distinct-key profile to the driver.
    sample = (joined.orderBy(F.xxhash64(F.col("movie_id"), F.lit(20261226)))
              .limit(SAMPLE_LIMIT).collect())
    rows = [r.asDict(recursive=True) for r in sample]
    return rows, joined


def load_selected_frames(spark, all_ids: list[str]):
    frames = {}
    for table, attr in TABLE_ATTRS.items():
        df = (spark.read.parquet(str(DATA_ROOT / table))
              .select(F.col("movie_id").cast("string").alias("movie_id"), F.col(attr).alias(attr))
              .filter(F.col("movie_id").isin(all_ids))
              .filter(F.col("movie_id").isNotNull())
              .persist(StorageLevel.MEMORY_AND_DISK))
        rows = df.count()
        if rows <= 0:
            raise RuntimeError(f"No selected rows loaded for {table}")
        frames[table] = df
        print(f"Materialized selected {table}: {rows:,} rows")
    return frames


def replicate_salt(df):
    return df.withColumn("_salt", F.explode(F.sequence(F.lit(0), F.lit(SALT_BUCKETS - 1))))


def build_query(frames, workload: str, strategy: str, salted_cast=None):
    tables, group_col = workload_specs()[workload]
    if strategy == "SALTED":
        joined = salted_cast
        for table in tables[1:]:
            joined = joined.join(replicate_salt(frames[table]), ["movie_id", "_salt"], "inner")
    else:
        inputs = [frames[t] for t in tables]
        if strategy == "REPARTITION":
            inputs = [x.repartition(PARTITIONS, "movie_id") for x in inputs]
        joined = inputs[0]
        for right in inputs[1:]:
            if strategy == "BROADCAST":
                joined = joined.join(F.broadcast(right), "movie_id", "inner")
            else:
                joined = joined.join(right, "movie_id", "inner")
    return joined.groupBy(group_col).agg(F.count(F.lit(1)).cast("long").alias("joined_rows"))


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    EVENT_DIR.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.appName("BD03_Expanded_JOB_Workload_Matrix_Package12")
             .config("spark.sql.shuffle.partitions", str(PARTITIONS))
             .config("spark.default.parallelism", str(PARTITIONS))
             .config("spark.eventLog.enabled", "true")
             .config("spark.eventLog.dir", EVENT_DIR.resolve().as_uri())
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    frames = {}
    salted_cache = []
    try:
        print("========== PACKAGE 12: EXPANDED JOB WORKLOAD MATRIX ==========")
        print("Spark:", spark.version)
        print("Data:", DATA_ROOT)
        print(f"Cohort size target={COHORT_SIZE}; per-key cap={PER_KEY_CAP:,}; cohort total cap={TOTAL_CAP:,}")
        candidate_rows, _ = build_candidate_sample(spark)
        cohorts = select_stratified_cohorts(candidate_rows, COHORT_SIZE, PER_KEY_CAP, TOTAL_CAP, min_ids=3)
        cohort_profile = []
        cohort_summary = []
        id_to_row = {}
        for band, selected in cohorts.items():
            total4 = sum(int(r["estimated_4way_rows"]) for r in selected)
            total_kw = sum(int(r["estimated_3way_keyword_rows"]) for r in selected)
            total_company = sum(int(r["estimated_3way_company_rows"]) for r in selected)
            for r in selected:
                id_to_row[r["movie_id"]] = r
                cohort_profile.append({"cohort": band, **{k: r[k] for k in (
                    "movie_id", "cast_info_rows", "movie_info_rows", "movie_keyword_rows",
                    "movie_companies_rows", "estimated_3way_keyword_rows",
                    "estimated_3way_company_rows", "estimated_4way_rows")}})
            cohort_summary.append({
                "cohort": band, "selected_movie_ids": len(selected),
                "total_estimated_3way_keyword_rows": total_kw,
                "total_estimated_3way_company_rows": total_company,
                "total_estimated_4way_rows": total4,
                "min_per_movie_4way_rows": min(int(r["estimated_4way_rows"]) for r in selected),
                "median_per_movie_4way_rows": sorted(int(r["estimated_4way_rows"]) for r in selected)[len(selected)//2],
                "max_per_movie_4way_rows": max(int(r["estimated_4way_rows"]) for r in selected),
            })
        union_ids = [r["movie_id"] for items in cohorts.values() for r in items]
        frames = load_selected_frames(spark, union_ids)
        salted_cast_global = (frames["cast_info"]
            .withColumn("_salt", F.pmod(F.xxhash64(F.monotonically_increasing_id()), F.lit(SALT_BUCKETS)))
            .persist(StorageLevel.MEMORY_AND_DISK))
        salted_cast_global.count()
        salted_cache.append(salted_cast_global)

        run_rows, summary_rows, correctness_rows, feature_rows = [], [], [], []
        workload_names = []
        for band, selected in cohorts.items():
            ids = [r["movie_id"] for r in selected]
            band_frames = {t: df.filter(F.col("movie_id").isin(ids)) for t, df in frames.items()}
            salted_cast = salted_cast_global.filter(F.col("movie_id").isin(ids))
            for workload, (tables, group_col) in workload_specs().items():
                name = f"{workload}__{band}"
                workload_names.append(name)
                if workload.startswith("3WAY") and group_col == "company_id":
                    total_join = sum(int(r["estimated_3way_company_rows"]) for r in selected)
                elif workload.startswith("3WAY"):
                    total_join = sum(int(r["estimated_3way_keyword_rows"]) for r in selected)
                else:
                    total_join = sum(int(r["estimated_4way_rows"]) for r in selected)
                id_estimates = [
                    int(r["estimated_3way_company_rows"] if workload.startswith("3WAY") and group_col == "company_id"
                        else r["estimated_3way_keyword_rows"] if workload.startswith("3WAY")
                        else r["estimated_4way_rows"]) for r in selected
                ]
                input_rows = sum(sum(int(r[f"{t}_rows"]) for t in tables) for r in selected)
                mean_est = sum(id_estimates) / len(id_estimates)
                feature_base = {
                    "workload": name, "cohort": band,
                    "join_arity": len(tables), "group_by_key": group_col,
                    "selected_movie_ids": len(ids), "input_rows": input_rows,
                    "estimated_join_rows": total_join,
                    "mean_per_movie_join_rows": mean_est,
                    "max_per_movie_join_rows": max(id_estimates),
                    "max_to_mean_join_rows": max(id_estimates) / mean_est if mean_est else 0.0,
                }
                spark.conf.set("spark.sql.adaptive.enabled", "false")
                reference = normalize_group_rows(build_query(band_frames, workload, "DEFAULT").collect())
                ref_checksum = stable_checksum(reference)
                ref_groups = len(reference)
                feature_rows.append({**feature_base, "output_groups": ref_groups})
                times = {s: [] for s in STRATEGIES}
                strategy_checksums = {}
                plan_written = set()
                workload_dir = OUT / "physical_plans"
                workload_dir.mkdir(parents=True, exist_ok=True)
                for run_type, run_no in [("WARMUP", 0)] + [("MEASURED", i) for i in range(1, MEASURED_RUNS + 1)]:
                    offset = (run_no + len(workload_names)) % len(STRATEGIES)
                    order = STRATEGIES if run_type == "WARMUP" else STRATEGIES[offset:] + STRATEGIES[:offset]
                    for strategy in order:
                        spark.conf.set("spark.sql.adaptive.enabled", "true" if strategy == "AQE" else "false")
                        query = build_query(band_frames, workload, strategy, salted_cast=salted_cast)
                        if strategy not in plan_written:
                            plan = query._jdf.queryExecution().executedPlan().toString()
                            (workload_dir / f"{name}__{strategy.lower()}.txt").write_text(plan, encoding="utf-8")
                            plan_written.add(strategy)
                        start = time.perf_counter()
                        candidate = normalize_group_rows(query.collect())
                        elapsed = validate_elapsed(time.perf_counter() - start)
                        checksum = stable_checksum(candidate)
                        if candidate != reference or checksum != ref_checksum:
                            raise RuntimeError(f"Correctness mismatch: {name}/{strategy}")
                        strategy_checksums[strategy] = checksum
                        if run_type == "MEASURED":
                            times[strategy].append(elapsed)
                        run_rows.append({
                            "workload": name, "cohort": band, "strategy": strategy,
                            "run_type": run_type, "run_number": run_no,
                            "runtime_seconds": elapsed, "output_groups": len(candidate),
                            "output_checksum": checksum, "correctness": "PASS",
                            "timer": "time.perf_counter",
                        })
                        print(f"{name} | {strategy} {run_type} {run_no}: {elapsed:.4f}s; groups={len(candidate)}; PASS")
                for strategy in STRATEGIES:
                    med, q1, q3 = summarize_times(times[strategy])
                    summary_rows.append({
                        "workload": name, "cohort": band, "strategy": strategy,
                        "measured_runs": MEASURED_RUNS, "median_runtime_seconds": med,
                        "q1_seconds": q1, "q3_seconds": q3,
                        "output_groups": ref_groups, "all_correct": True,
                        "output_checksum": strategy_checksums[strategy],
                    })
                    correctness_rows.append({
                        "workload": name, "cohort": band, "strategy": strategy,
                        "reference_groups": ref_groups, "candidate_groups": ref_groups,
                        "reference_checksum": ref_checksum,
                        "candidate_checksum": strategy_checksums[strategy],
                        "mismatched_groups": 0, "correctness": "PASS",
                    })

        write_csv(OUT / "cohort_profile.csv", cohort_profile)
        write_csv(OUT / "cohort_summary.csv", cohort_summary)
        write_csv(OUT / "workload_features.csv", feature_rows)
        write_csv(OUT / "multiway_benchmark_runs.csv", run_rows)
        write_csv(OUT / "multiway_benchmark_summary.csv", summary_rows)
        write_csv(OUT / "multiway_correctness_validation.csv", correctness_rows)
        invalid = sum(1 for r in run_rows if float(r["runtime_seconds"]) <= 0)
        if invalid:
            raise RuntimeError(f"Invalid timer rows: {invalid}")
        summary = {
            "status": "PASS_PACKAGE12_EXPANDED_JOB_WORKLOAD_MATRIX",
            "spark_version": spark.version,
            "cohort_names": list(cohorts),
            "cohort_size_target": COHORT_SIZE,
            "cohort_selected_sizes": {k: len(v) for k, v in cohorts.items()},
            "cohort_ids_disjoint": True,
            "candidate_sample_size": len(candidate_rows),
            "candidate_sampling": f"Deterministic xxhash64 sample, max {SAMPLE_LIMIT} eligible common movie IDs",
            "workload_template_count": len(workload_specs()),
            "workload_instance_count": len(workload_names),
            "workload_instances": workload_names,
            "strategy_count": len(STRATEGIES),
            "strategies": STRATEGIES,
            "warmups_per_strategy_per_workload": 1,
            "measured_runs_per_strategy_per_workload": MEASURED_RUNS,
            "benchmark_summary_rows": len(summary_rows),
            "correctness_rows": len(correctness_rows),
            "correctness_failures": 0,
            "invalid_timer_rows": invalid,
            "timer": "time.perf_counter",
            "partitions": PARTITIONS,
            "salt_buckets": SALT_BUCKETS,
            "per_movie_4way_cap": PER_KEY_CAP,
            "per_cohort_total_4way_cap": TOTAL_CAP,
            "joined_output_rows_collected": False,
            "collected_output": "Only final grouped aggregate rows were collected for exact equality and checksum validation.",
            "scope_note": "Expanded bounded single-node JOB multiway join/group-by matrix. Cohorts are deterministic hash samples stratified by estimated per-movie 4-way expansion; not full JOB-scale or multi-node evidence. SALTED distributes the movie_id join using replicated right inputs; it does not implement BPAG-R or Catalyst/JVM integration.",
            "event_log_directory": str(EVENT_DIR),
            "generated_utc": datetime.now(timezone.utc).isoformat(),
        }
        (OUT / "package12_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        report_lines = [
            "BD-03 PACKAGE 12 — EXPANDED JOB WORKLOAD MATRIX",
            f"Status: {summary['status']}", f"Spark: {spark.version}",
            f"Cohort sizes: {summary['cohort_selected_sizes']}",
            f"Workload templates: {len(workload_specs())}; instances: {len(workload_names)}",
            f"Strategy summaries: {len(summary_rows)}; correctness validations: {len(correctness_rows)}; failures: 0",
            "Each strategy/workload instance: 1 warmup + 5 measured runs.",
            "Only grouped aggregates were collected for correctness; joined raw rows were not collected.",
            "This is bounded, single-node JOB evidence; not Catalyst/JVM, BPAG-R, or multi-node validation.",
        ]
        (OUT / "package12_report.txt").write_text("\n".join(report_lines) + "\n", encoding="utf-8")
        print("========== PACKAGE 12 COMPLETE ==========")
        print(json.dumps(summary, indent=2))
    finally:
        for df in frames.values():
            try: df.unpersist()
            except Exception: pass
        for df in salted_cache:
            try: df.unpersist()
            except Exception: pass
        spark.stop()


if __name__ == "__main__":
    main()
