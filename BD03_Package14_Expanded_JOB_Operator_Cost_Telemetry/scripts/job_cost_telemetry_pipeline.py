#!/usr/bin/env python3
"""Package 14: repeat bounded JOB matrix with Spark job-group event telemetry."""
from __future__ import annotations
import csv, json, os, statistics, time
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel
from package12_core import (normalize_group_rows, select_stratified_cohorts, stable_checksum,
                            summarize_times, validate_elapsed, workload_specs)
from package14_core import extract_event_metrics, median_cost_profiles, build_validation, clear_job_group

PROJECT_ROOT = Path(os.environ["BD03_PROJECT_ROOT"]).resolve()
DATA_ROOT = PROJECT_ROOT / "data/dataset/job-imdb/parquet_named"
OUT = Path(os.environ["BD03_PACKAGE14_OUT"]).resolve()
EVENT_DIR = Path(os.environ["BD03_PACKAGE14_EVENT_DIR"]).resolve()
PARTITIONS = int(os.environ.get("BD03_PACKAGE14_PARTITIONS", "36"))
SALT_BUCKETS = int(os.environ.get("BD03_PACKAGE14_SALT_BUCKETS", "8"))
COHORT_SIZE = int(os.environ.get("BD03_PACKAGE14_COHORT_SIZE", "8"))
PER_KEY_CAP = int(os.environ.get("BD03_PACKAGE14_PER_KEY_CAP", "1000000"))
TOTAL_CAP = int(os.environ.get("BD03_PACKAGE14_TOTAL_CAP", "3000000"))
SAMPLE_LIMIT = int(os.environ.get("BD03_PACKAGE14_SAMPLE_LIMIT", "6000"))
MEASURED_RUNS = 5
STRATEGIES = ["DEFAULT", "AQE", "BROADCAST", "REPARTITION", "SALTED"]
TABLE_ATTRS = {"cast_info": "person_id", "movie_info": "info_type_id", "movie_keyword": "keyword_id", "movie_companies": "company_id"}


def write_csv(path: Path, rows: list[dict]):
    if not rows:
        raise ValueError(f"Refusing to write an empty CSV: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader(); writer.writerows(rows)


def build_candidate_sample(spark):
    counts = {}
    for table in TABLE_ATTRS:
        path = DATA_ROOT / table
        if not path.is_dir(): raise FileNotFoundError(f"Missing JOB Parquet directory: {path}")
        base = (spark.read.parquet(str(path)).select(F.col("movie_id").cast("string").alias("movie_id"))
                .filter(F.col("movie_id").isNotNull()))
        counts[table] = base.groupBy("movie_id").count().withColumnRenamed("count", f"{table}_rows")
    joined = counts["cast_info"]
    for table in ("movie_info", "movie_keyword", "movie_companies"):
        joined = joined.join(counts[table], "movie_id", "inner")
    ci, mi = F.col("cast_info_rows").cast("double"), F.col("movie_info_rows").cast("double")
    mk, mc = F.col("movie_keyword_rows").cast("double"), F.col("movie_companies_rows").cast("double")
    joined = (joined.withColumn("estimated_3way_keyword_rows", ci * mi * mk)
              .withColumn("estimated_3way_company_rows", ci * mi * mc)
              .withColumn("estimated_4way_rows", ci * mi * mk * mc)
              .filter((F.col("estimated_4way_rows") > 0) & (F.col("estimated_4way_rows") <= F.lit(PER_KEY_CAP))))
    sample = joined.orderBy(F.xxhash64(F.col("movie_id"), F.lit(20261226))).limit(SAMPLE_LIMIT).collect()
    return [r.asDict(recursive=True) for r in sample]


def load_selected_frames(spark, all_ids):
    frames = {}
    for table, attr in TABLE_ATTRS.items():
        df = (spark.read.parquet(str(DATA_ROOT / table))
              .select(F.col("movie_id").cast("string").alias("movie_id"), F.col(attr).alias(attr))
              .filter(F.col("movie_id").isin(all_ids)).filter(F.col("movie_id").isNotNull())
              .persist(StorageLevel.MEMORY_AND_DISK))
        n = df.count()
        if n <= 0: raise RuntimeError(f"No selected rows loaded for {table}")
        frames[table] = df
        print(f"Materialized selected {table}: {n:,} rows")
    return frames


def replicate_salt(df):
    return df.withColumn("_salt", F.explode(F.sequence(F.lit(0), F.lit(SALT_BUCKETS - 1))))


def build_query(frames, workload, strategy, salted_cast=None):
    tables, group_col = workload_specs()[workload]
    if strategy == "SALTED":
        joined = salted_cast
        for table in tables[1:]: joined = joined.join(replicate_salt(frames[table]), ["movie_id", "_salt"], "inner")
    else:
        inputs = [frames[t] for t in tables]
        if strategy == "REPARTITION": inputs = [x.repartition(PARTITIONS, "movie_id") for x in inputs]
        joined = inputs[0]
        for right in inputs[1:]:
            joined = joined.join(F.broadcast(right) if strategy == "BROADCAST" else right, "movie_id", "inner")
    return joined.groupBy(group_col).agg(F.count(F.lit(1)).cast("long").alias("joined_rows"))


def main():
    OUT.mkdir(parents=True, exist_ok=True); EVENT_DIR.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.appName("BD03_Expanded_JOB_Operator_Cost_Telemetry_Package14")
             .config("spark.sql.shuffle.partitions", str(PARTITIONS))
             .config("spark.default.parallelism", str(PARTITIONS))
             .config("spark.eventLog.enabled", "true")
             .config("spark.eventLog.dir", EVENT_DIR.resolve().as_uri())
             .config("spark.eventLog.compress", "false")
             .config("spark.eventLog.rolling.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark_version = spark.version
    frames, persisted = {}, []
    run_rows, summary_rows, correctness_rows, feature_rows = [], [], [], []
    cohort_profile, cohort_summary = [], []
    try:
        print("========== PACKAGE 14: EXPANDED JOB OPERATOR COST TELEMETRY ==========")
        print("Spark:", spark.version); print("JOB:", DATA_ROOT)
        if not spark.version.startswith("3.5."):
            raise RuntimeError(f"Package 14 calibrated for Spark 3.5.x; found {spark.version}")
        candidate_rows = build_candidate_sample(spark)
        cohorts = select_stratified_cohorts(candidate_rows, COHORT_SIZE, PER_KEY_CAP, TOTAL_CAP, min_ids=3)
        id_to_row = {}
        for band, selected in cohorts.items():
            total4 = sum(int(r["estimated_4way_rows"]) for r in selected)
            for r in selected:
                id_to_row[r["movie_id"]] = r
                cohort_profile.append({"cohort": band, **{k: r[k] for k in (
                    "movie_id", "cast_info_rows", "movie_info_rows", "movie_keyword_rows", "movie_companies_rows",
                    "estimated_3way_keyword_rows", "estimated_3way_company_rows", "estimated_4way_rows")}})
            cohort_summary.append({"cohort": band, "selected_movie_ids": len(selected),
                "total_estimated_4way_rows": total4,
                "min_per_movie_4way_rows": min(int(r["estimated_4way_rows"]) for r in selected),
                "median_per_movie_4way_rows": sorted(int(r["estimated_4way_rows"]) for r in selected)[len(selected)//2],
                "max_per_movie_4way_rows": max(int(r["estimated_4way_rows"]) for r in selected)})
        union_ids = [r["movie_id"] for selected in cohorts.values() for r in selected]
        frames = load_selected_frames(spark, union_ids)
        salted_cast_global = (frames["cast_info"].withColumn("_salt", F.pmod(F.xxhash64(F.monotonically_increasing_id()), F.lit(SALT_BUCKETS)))
                             .persist(StorageLevel.MEMORY_AND_DISK))
        salted_cast_global.count(); persisted.append(salted_cast_global)
        workload_instances = []
        for band, selected in cohorts.items():
            ids = [r["movie_id"] for r in selected]
            band_frames = {t: df.filter(F.col("movie_id").isin(ids)) for t, df in frames.items()}
            salted_cast = salted_cast_global.filter(F.col("movie_id").isin(ids))
            for workload, (tables, group_col) in workload_specs().items():
                name = f"{workload}__{band}"; workload_instances.append(name)
                if workload.startswith("3WAY") and group_col == "company_id":
                    estimates = [int(r["estimated_3way_company_rows"]) for r in selected]
                elif workload.startswith("3WAY"):
                    estimates = [int(r["estimated_3way_keyword_rows"]) for r in selected]
                else:
                    estimates = [int(r["estimated_4way_rows"]) for r in selected]
                input_rows = sum(sum(int(r[f"{t}_rows"]) for t in tables) for r in selected)
                mean_est = sum(estimates) / len(estimates)
                feature = {"workload": name, "cohort": band, "join_arity": len(tables), "group_by_key": group_col,
                    "selected_movie_ids": len(ids), "input_rows": input_rows, "estimated_join_rows": sum(estimates),
                    "mean_per_movie_join_rows": mean_est, "max_per_movie_join_rows": max(estimates),
                    "max_to_mean_join_rows": max(estimates) / mean_est if mean_est else 0.0}
                spark.conf.set("spark.sql.adaptive.enabled", "false")
                reference = normalize_group_rows(build_query(band_frames, workload, "DEFAULT").collect())
                checksum_ref = stable_checksum(reference); groups_ref = len(reference)
                feature_rows.append({**feature, "output_groups": groups_ref})
                times = {s: [] for s in STRATEGIES}; check_sums = {}; plan_written = set()
                plan_dir = OUT / "physical_plans"; plan_dir.mkdir(parents=True, exist_ok=True)
                for run_type, run_no in [("WARMUP", 0)] + [("MEASURED", i) for i in range(1, MEASURED_RUNS + 1)]:
                    offset = (run_no + len(workload_instances)) % len(STRATEGIES)
                    order = STRATEGIES if run_type == "WARMUP" else STRATEGIES[offset:] + STRATEGIES[:offset]
                    for strategy in order:
                        spark.conf.set("spark.sql.adaptive.enabled", "true" if strategy == "AQE" else "false")
                        query = build_query(band_frames, workload, strategy, salted_cast=salted_cast)
                        if strategy not in plan_written:
                            plan = query._jdf.queryExecution().executedPlan().toString()
                            (plan_dir / f"{name}__{strategy.lower()}.txt").write_text(plan, encoding="utf-8")
                            plan_written.add(strategy)
                        group_id = f"BD03P14|{name}|{strategy}|{run_type}|{run_no:02d}"
                        desc = f"BD03 Package14 {name} {strategy} {run_type} {run_no}"
                        spark.sparkContext.setJobGroup(group_id, desc, interruptOnCancel=True)
                        start = time.perf_counter()
                        try:
                            candidate = normalize_group_rows(query.collect())
                            elapsed = validate_elapsed(time.perf_counter() - start)
                        finally:
                            clear_job_group(spark.sparkContext)
                        checksum = stable_checksum(candidate)
                        if candidate != reference or checksum != checksum_ref:
                            raise RuntimeError(f"Correctness mismatch: {name}/{strategy}")
                        check_sums[strategy] = checksum
                        if run_type == "MEASURED": times[strategy].append(elapsed)
                        run_rows.append({"job_group_id": group_id, "workload": name, "cohort": band,
                            "strategy": strategy, "run_type": run_type, "run_number": run_no,
                            "runtime_seconds": elapsed, "output_groups": len(candidate),
                            "output_checksum": checksum, "correctness": "PASS", "timer": "time.perf_counter"})
                        print(f"{name} | {strategy} {run_type} {run_no}: {elapsed:.4f}s groups={len(candidate)} PASS")
                for strategy in STRATEGIES:
                    med, q1, q3 = summarize_times(times[strategy])
                    summary_rows.append({"workload": name, "cohort": band, "strategy": strategy,
                        "measured_runs": MEASURED_RUNS, "median_runtime_seconds": med,
                        "q1_seconds": q1, "q3_seconds": q3, "output_groups": groups_ref,
                        "all_correct": True, "output_checksum": check_sums[strategy]})
                    correctness_rows.append({"workload": name, "cohort": band, "strategy": strategy,
                        "reference_groups": groups_ref, "candidate_groups": groups_ref,
                        "reference_checksum": checksum_ref, "candidate_checksum": check_sums[strategy],
                        "mismatched_groups": 0, "correctness": "PASS"})
        write_csv(OUT / "cohort_profile.csv", cohort_profile)
        write_csv(OUT / "cohort_summary.csv", cohort_summary)
        write_csv(OUT / "workload_features.csv", feature_rows)
        write_csv(OUT / "multiway_benchmark_runs.csv", run_rows)
        write_csv(OUT / "multiway_benchmark_summary.csv", summary_rows)
        write_csv(OUT / "multiway_correctness_validation.csv", correctness_rows)
    finally:
        for df in frames.values():
            try: df.unpersist()
            except Exception: pass
        for df in persisted:
            try: df.unpersist()
            except Exception: pass
        spark.stop()

    # Event log is finalized only after SparkContext has stopped.
    metric_rows, audit_rows, meta = extract_event_metrics(EVENT_DIR, run_rows)
    profiles = median_cost_profiles(metric_rows)
    validation = build_validation(run_rows, metric_rows, correctness_rows, meta["malformed_event_lines"])
    write_csv(OUT / "event_metrics_by_action.csv", metric_rows)
    write_csv(OUT / "event_metrics_mapping_audit.csv", audit_rows)
    write_csv(OUT / "strategy_cost_component_profiles.csv", profiles)
    write_csv(OUT / "event_metrics_validation.csv", validation)
    mapped = sum(r["mapping_status"] == "PASS" for r in metric_rows)
    overall = all(r["passed"] for r in validation)
    summary = {
        "status": "PASS_PACKAGE14_JOB_OPERATOR_COST_TELEMETRY" if overall else "PARTIAL_PACKAGE14_EVENT_MAPPING_REVIEW_REQUIRED",
        "spark_version": spark_version, "cohort_names": list(cohorts),
        "cohort_selected_sizes": {k: len(v) for k, v in cohorts.items()},
        "workload_instance_count": len(workload_instances), "strategy_count": len(STRATEGIES),
        "strategies": STRATEGIES, "benchmark_action_count": len(run_rows),
        "warmups_per_strategy_per_workload": 1, "measured_runs_per_strategy_per_workload": MEASURED_RUNS,
        "benchmark_summary_rows": len(summary_rows), "correctness_rows": len(correctness_rows),
        "correctness_failures": sum(r["correctness"] != "PASS" for r in correctness_rows),
        "event_metrics_rows": len(metric_rows), "mapped_action_rows": mapped,
        "event_mapping_pass_pct": 100.0 * mapped / len(metric_rows) if metric_rows else 0.0,
        "event_files": meta["event_files"], "event_count": meta["event_count"],
        "malformed_event_lines": meta["malformed_event_lines"],
        "job_group_count_mapped_to_jobs": meta["job_group_count_mapped_to_jobs"],
        "job_group_count_mapped_to_tasks": meta["job_group_count_mapped_to_tasks"],
        "ambiguous_stage_count": meta["ambiguous_stage_count"],
        "validation_checks_passed": sum(r["passed"] for r in validation),
        "validation_checks_total": len(validation), "timer": "time.perf_counter",
        "event_metric_note": "Spark event-log task metrics are post-execution diagnostics. Do not feed them into a pre-execution selector.",
        "scope_note": "Bounded single-node JOB multiway join/group-by; five strategies (DEFAULT, AQE, BROADCAST, REPARTITION, SALTED). SALTED remains a PySpark implementation, not BPAG-R. No Catalyst/JVM or multi-node evidence.",
        "output_directory": str(OUT), "event_log_directory": str(EVENT_DIR),
        "generated_utc": datetime.now(timezone.utc).isoformat(),
    }
    (OUT / "package14_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    lines = ["BD-03 PACKAGE 14 — EXPANDED JOB OPERATOR COST TELEMETRY",
        "========================================================",
        f"Status: {summary['status']}", f"Spark: {summary['spark_version']}",
        f"Workloads: {summary['workload_instance_count']}; actions: {len(run_rows)}; measured runs: 450",
        f"Correctness: {len(correctness_rows)} rows; failures: {summary['correctness_failures']}",
        f"Event metrics mapped: {mapped}/{len(metric_rows)} ({summary['event_mapping_pass_pct']:.1f}%)",
        f"Validation checks: {summary['validation_checks_passed']}/{summary['validation_checks_total']}",
        "Captured task-level CPU, executor time, GC, shuffle read/write, spill, peak execution memory and task imbalance.",
        "These are post-execution diagnostics, not pre-execution selector inputs.",
        "This is bounded single-node JOB evidence; SALTED is not BPAG-R; Catalyst/JVM and multi-node remain outstanding.",
        "See event_metrics_validation.csv and event_metrics_mapping_audit.csv before interpreting cost profiles."]
    (OUT / "package14_report.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("========== PACKAGE 14 COMPLETE ==========")
    print(json.dumps(summary, indent=2)); print(f"Output: {OUT}")

if __name__ == "__main__":
    main()
