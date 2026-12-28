#!/usr/bin/env python3
"""Package 16: BPAG-R join-key routing feasibility on bounded JOB cohorts.

This is a partition-load feasibility audit, not a full Catalyst integration or
an end-to-end SQL join benchmark. It evaluates exact and step-size-sampled
per-movie join-work estimates against exact join expansion weights.
"""
from __future__ import annotations
import csv, json, os, statistics, sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from bpag_r_core import step_size_sample, estimate_key_distribution, calculate_partition_count
from package16_core import compute_join_weights, hash_assignments, evaluate_assignments, build_bpag_plan, summarize_sampling

PROJECT_ROOT = Path(os.environ["BD03_PROJECT_ROOT"]).resolve()
DATA_ROOT = PROJECT_ROOT / "data/dataset/job-imdb/parquet_named"
OUT = Path(os.environ["BD03_PACKAGE16_OUT"]).resolve()
INPUT_RUN = Path(os.environ["BD03_PACKAGE16_INPUT_RUN"]).resolve()
PARTITIONS = int(os.environ.get("BD03_PACKAGE16_PARTITIONS", "36"))
SAMPLE_RATES = (0.03, 0.15)
TABLE_ATTRS = {"cast_info": "person_id", "movie_info": "info_type_id", "movie_keyword": "keyword_id", "movie_companies": "company_id"}
WORKLOADS = {
    "3WAY_INFO_TYPE": (["cast_info", "movie_info", "movie_keyword"], "info_type_id"),
    "3WAY_KEYWORD": (["cast_info", "movie_info", "movie_keyword"], "keyword_id"),
    "3WAY_COMPANY": (["cast_info", "movie_info", "movie_companies"], "company_id"),
    "4WAY_INFO_TYPE": (["cast_info", "movie_info", "movie_keyword", "movie_companies"], "info_type_id"),
    "4WAY_KEYWORD": (["cast_info", "movie_info", "movie_keyword", "movie_companies"], "keyword_id"),
    "4WAY_COMPANY": (["cast_info", "movie_info", "movie_keyword", "movie_companies"], "company_id"),
}


def read_csv_rows(path: Path):
    with path.open("r", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(path: Path, rows: list[dict]):
    if not rows:
        raise ValueError(f"Refusing to write empty output: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader(); w.writerows(rows)


def latest_package14(root: Path) -> Path:
    base = root / "results/job_cost_telemetry_v1"
    candidates = sorted(p for p in base.glob("run_*") if (p / "cohort_profile.csv").is_file())
    if not candidates:
        raise FileNotFoundError(f"No Package 14 cohort_profile.csv under {base}")
    return candidates[-1]


def load_cohorts(profile_rows):
    cohorts = defaultdict(list)
    for row in profile_rows:
        cohorts[row["cohort"]].append(str(row["movie_id"]))
    if set(cohorts) != {"LOW_EXPANSION", "MID_EXPANSION", "HIGH_EXPANSION"}:
        raise ValueError(f"Expected the three Package 14 expansion cohorts, got {sorted(cohorts)}")
    for band in cohorts:
        cohorts[band] = sorted(set(cohorts[band]))
    return dict(cohorts)


def collect_table_keys(spark, table: str, movie_ids: list[str]):
    frame = (spark.read.parquet(str(DATA_ROOT / table))
             .select(F.col("movie_id").cast("string").alias("movie_id"))
             .filter(F.col("movie_id").isin(movie_ids))
             .filter(F.col("movie_id").isNotNull()))
    rdd = frame.rdd.map(lambda row: str(row[0])).cache()
    try:
        row_count = rdd.count()
        exact = {str(k): int(v) for k, v in rdd.countByValue().items()}
        partitions = rdd.glom().collect()
        if sum(exact.values()) != row_count:
            raise AssertionError(f"Count conservation failed for {table}")
        return exact, partitions, row_count
    finally:
        rdd.unpersist()


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    if not INPUT_RUN.is_dir():
        raise FileNotFoundError(INPUT_RUN)
    profile_path = INPUT_RUN / "cohort_profile.csv"
    profile = read_csv_rows(profile_path)
    cohorts = load_cohorts(profile)

    spark = (SparkSession.builder.appName("BD03_Package16_BPAGR_Join_Routing_Feasibility")
             .config("spark.sql.shuffle.partitions", str(PARTITIONS))
             .config("spark.default.parallelism", str(PARTITIONS))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    sample_rows, workload_rows, assignment_rows, partition_rows, formula_rows = [], [], [], [], []
    try:
        print("========== BD-03 PACKAGE 16: BPAG-R JOIN ROUTING FEASIBILITY ==========")
        print("Spark:", spark.version)
        print("Package 14 input:", INPUT_RUN)
        print("Partitions (fixed for comparable routing):", PARTITIONS)
        print("Scope: per-movie join-work distribution audit; no SQL strategy timings are produced.")

        for cohort, movie_ids in cohorts.items():
            exact_counts, row_partitions, table_row_totals = {}, {}, {}
            sampled_counts = {rate: {} for rate in SAMPLE_RATES}
            for table in TABLE_ATTRS:
                counts, partitions, row_count = collect_table_keys(spark, table, movie_ids)
                exact_counts[table] = counts
                row_partitions[table] = partitions
                table_row_totals[table] = row_count
                for rate in SAMPLE_RATES:
                    samples, actual_sample_count = step_size_sample(
                        partitions, sample_rate=rate, mu1=0.6, mu2=0.6,
                        seed=20261226 + int(rate * 1000) + len(table),
                    )
                    estimates = estimate_key_distribution(samples, rate) if samples else {}
                    sampled_counts[rate][table] = estimates
                    sample_rows.append({
                        **summarize_sampling(counts, samples, rate, table, cohort),
                        "actual_sample_count": actual_sample_count,
                        "table_row_count_check": row_count,
                    })

            for workload, (tables, group_col) in WORKLOADS.items():
                workload_name = f"{workload}__{cohort}"
                exact_weights = compute_join_weights(exact_counts, tables)
                if not exact_weights:
                    raise RuntimeError(f"No common join keys for {workload_name}")
                hash_map = hash_assignments(exact_weights, PARTITIONS)
                policies = [("MURMUR3_HASH_BASELINE", hash_map, 0, "HASH")]

                oracle_plan = build_bpag_plan(exact_weights, PARTITIONS, seed=20261226)
                if oracle_plan is None:
                    raise RuntimeError("Oracle BPAG-R plan unexpectedly empty")
                policies.append(("BPAGR_ORACLE_ESTIMATE", oracle_plan["all_assignments"], 0, "ORACLE"))

                for rate in SAMPLE_RATES:
                    est_weights = compute_join_weights(sampled_counts[rate], tables)
                    plan = build_bpag_plan(est_weights, PARTITIONS, seed=20261226, sample_rate=rate) if est_weights else None
                    policy = f"BPAGR_SAMPLED_{int(rate*100):02d}PCT"
                    if plan is None:
                        policies.append((policy + "_HASH_FALLBACK", {}, len(exact_weights), "NO_SAMPLE_OVERLAP"))
                    else:
                        fallback = len(set(exact_weights) - set(plan["all_assignments"]))
                        policies.append((policy, plan["all_assignments"], fallback, "SAMPLED"))

                    # Eq. 11 is logged as a diagnostic recommendation; fixed 36 partitions are
                    # retained across policies to isolate assignment quality.
                    if est_weights:
                        formula = calculate_partition_count(
                            sampled_pair_count=max(1, int(sum(est_weights.values()))),
                            executor_cores=4, cluster_executors=1,
                            max_key_frequency=max(est_weights.values()), phi=2,
                        )
                    else:
                        formula = {"partition_count": None, "Ap": None, "Vmax": None, "gcd": None}
                    formula_rows.append({"workload": workload_name, "sample_rate": rate,
                        "eq11_recommended_partitions_diagnostic": formula.get("partition_count"),
                        "Ap": formula.get("Ap"), "Vmax": formula.get("Vmax"),
                        "gcd": formula.get("gcd"), "fixed_comparison_partitions": PARTITIONS,
                        "eq11_partition_count_applied": False})

                for policy_name, assignment, fallback_n, kind in policies:
                    evaluated, metrics = evaluate_assignments(
                        exact_weights, assignment, PARTITIONS, fallback_hash=True)
                    total_weight = sum(exact_weights.values())
                    if metrics["total_exact_join_work"] != total_weight or not metrics["load_conservation_pass"]:
                        raise AssertionError(f"Load conservation failed: {workload_name}/{policy_name}")
                    if metrics["assigned_key_count"] != len(exact_weights):
                        raise AssertionError("Not every exact key was routed")
                    max_estimated_key = max(exact_weights.values())
                    metrics.update({
                        "workload": workload_name, "cohort": cohort,
                        "query_template": workload, "join_arity": len(tables),
                        "group_by_key": group_col, "policy": policy_name,
                        "policy_kind": kind, "common_movie_keys": len(exact_weights),
                        "estimated_exact_join_work": total_weight,
                        "maximum_key_exact_join_work": max_estimated_key,
                        "reported_plan_fallback_keys": fallback_n,
                    })
                    workload_rows.append(metrics)
                    for row in evaluated:
                        assignment_rows.append({
                            "workload": workload_name, "cohort": cohort,
                            "query_template": workload, "policy": policy_name,
                            **row,
                        })
                    loads = [0] * PARTITIONS
                    for row in evaluated:
                        loads[int(row["partition_id"])] += int(row["exact_join_work"])
                    for pid, load in enumerate(loads):
                        partition_rows.append({"workload": workload_name, "cohort": cohort,
                            "policy": policy_name, "partition_id": pid,
                            "exact_join_work": load})

                print(f"{workload_name}: {len(exact_weights)} keys, exact join-work={sum(exact_weights.values()):,}; policies={len(policies)}")

        # Per-workload relative comparison against hash baseline.
        by_key = {(r["workload"], r["policy"]): r for r in workload_rows}
        comparisons = []
        for row in workload_rows:
            if row["policy"] == "MURMUR3_HASH_BASELINE":
                continue
            base = by_key[(row["workload"], "MURMUR3_HASH_BASELINE")]
            comparisons.append({
                "workload": row["workload"], "cohort": row["cohort"], "policy": row["policy"],
                "hash_max_to_mean": base["max_to_mean_load_ratio"],
                "candidate_max_to_mean": row["max_to_mean_load_ratio"],
                "max_to_mean_change_pct": 100.0 * (row["max_to_mean_load_ratio"] / base["max_to_mean_load_ratio"] - 1.0) if base["max_to_mean_load_ratio"] else 0.0,
                "hash_cv": base["partition_load_cv"], "candidate_cv": row["partition_load_cv"],
                "max_single_key_fraction": row["max_single_key_fraction"],
                "single_key_lower_bound_max_to_mean": row["single_key_lower_bound_max_to_mean"],
            })

        write_csv(OUT / "sampling_diagnostics.csv", sample_rows)
        write_csv(OUT / "workload_partition_load_summary.csv", workload_rows)
        write_csv(OUT / "key_partition_assignments.csv", assignment_rows)
        write_csv(OUT / "partition_loads.csv", partition_rows)
        write_csv(OUT / "hash_vs_bpag_comparison.csv", comparisons)
        write_csv(OUT / "eq11_partition_count_audit.csv", formula_rows)

        policies = sorted({r["policy"] for r in workload_rows})
        summary = {
            "status": "PASS_PACKAGE16_BPAGR_JOIN_ROUTING_FEASIBILITY_AUDIT",
            "spark_version": spark.version,
            "input_package14_run": str(INPUT_RUN),
            "cohort_names": list(cohorts),
            "cohort_sizes": {k: len(v) for k, v in cohorts.items()},
            "workload_instances": len(cohorts) * len(WORKLOADS),
            "workload_templates": list(WORKLOADS),
            "policies": policies,
            "partition_count_fixed_for_comparison": PARTITIONS,
            "sample_rates": list(SAMPLE_RATES),
            "sampling_method": "BPAG-R Algorithm 1 step_size_sample over each JOB table RDD's observed Spark partitions; estimates combined by multiplying per-table estimated key counts.",
            "bpag_core": "Copied BPAG-R implementation: MurmurHash3, weighted high/low key assignment, deterministic collision probing. Existing audited adapter; not asserted to be a complete paper reproduction.",
            "correctness_scope": "Exact conservation of per-movie estimated join-work mass across routing partitions; not SQL result equivalence or end-to-end join execution.",
            "heavy_key_limitation": "Each movie_id is assigned to exactly one partition. A single very heavy movie_id cannot be divided across partitions by this key-to-partition adapter; reported single-key lower bound quantifies this constraint.",
            "eq11_scope": "Equation 11 partition-count recommendation is logged only; fixed 36 partitions are used across all policies for a controlled assignment comparison.",
            "telemetry_or_runtime_claims": "No runtime speedup, executor telemetry, Catalyst/JVM integration, or multi-node claim is made by this audit.",
            "workload_summary_rows": len(workload_rows),
            "key_assignment_rows": len(assignment_rows),
            "partition_load_rows": len(partition_rows),
            "load_conservation_failures": 0,
            "generated_utc": datetime.now(timezone.utc).isoformat(),
            "output_directory": str(OUT),
        }
        (OUT / "package16_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        lines = [
            "BD-03 PACKAGE 16 — BPAG-R JOIN-KEY ROUTING FEASIBILITY AUDIT",
            f"Status: {summary['status']}", f"Spark: {spark.version}",
            f"Workload instances: {summary['workload_instances']}; policy summaries: {len(workload_rows)}",
            f"Policies: {', '.join(policies)}", f"Load conservation failures: 0",
            "This package evaluates partition-load distribution using exact join-work weights.",
            "It does NOT execute SQL joins or measure runtime speedups.",
            "The key-to-partition BPAG-R adapter assigns each movie_id to one partition; a single hot key is not split.",
            "Sampled plans use Algorithm 1 step-size samples from each input relation, then multiply estimated per-key frequencies.",
            "See hash_vs_bpag_comparison.csv and eq11_partition_count_audit.csv.",
        ]
        (OUT / "package16_report.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
        print("========== PACKAGE 16 COMPLETE ==========")
        print(json.dumps(summary, indent=2))
        print("Report:", OUT / "package16_report.txt")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
