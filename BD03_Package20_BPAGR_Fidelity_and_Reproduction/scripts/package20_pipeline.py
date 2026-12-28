#!/usr/bin/env python3
"""Spark 3.5 BPAG-R fidelity/reproduction audit on deterministic Zipf RDDs."""
from __future__ import annotations

import csv
import json
import math
import os
import random
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from bpag_r_core import (
    murmurhash3_32,
    step_size_sample,
    estimate_key_distribution,
    calculate_partition_count,
    build_partition_plan,
)
from package20_core import audit_findings, load_metrics, stable_signature

ROOT = Path(os.environ.get("BD03_PROJECT_ROOT", Path.cwd())).resolve()
OUT_ROOT = ROOT / "results" / "bpag_fidelity_reproduction_v1"
PARTITIONS = int(os.environ.get("BD03_P20_PARTITIONS", "36"))
ROWS = int(os.environ.get("BD03_P20_ROWS", "100000"))
DOMAIN = int(os.environ.get("BD03_P20_DOMAIN", "2000"))
RATES = (0.03, 0.15)
ZIPF_S = (0.5, 1.0, 1.5, 2.0)


def write_csv(path: Path, rows: list[dict], fieldnames: list[str] | None = None):
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fields = fieldnames or list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def zipf_records(s: float, n_rows: int, domain: int, seed: int):
    rng = random.Random(seed)
    weights = [1.0 / (rank ** s) for rank in range(1, domain + 1)]
    total = sum(weights)
    cumulative = []
    c = 0.0
    for w in weights:
        c += w / total
        cumulative.append(c)
    from bisect import bisect_left
    return [(bisect_left(cumulative, rng.random()) + 1, 1) for _ in range(n_rows)]


def stats_for_rdd(rdd, partition_count: int, expected_counts: dict[int, int], total_rows: int):
    rows = rdd.mapPartitionsWithIndex(lambda pid, it: [(pid, sum(1 for _ in it))]).collect()
    loads = [0] * partition_count
    for pid, count in rows:
        loads[int(pid)] = int(count)
    if abs(sum(loads) - total_rows) != 0:
        raise RuntimeError(f"load conservation failed: {sum(loads)} != {total_rows}")
    output_counts = dict(rdd.map(lambda kv: (int(kv[0]), 1)).countByKey())
    if output_counts != expected_counts:
        raise RuntimeError("per-key counts changed after repartition")
    met = load_metrics(loads, total_rows, max(expected_counts.values()))
    return loads, met, stable_signature(output_counts)


def run(spark):
    run_id = datetime.now(timezone.utc).strftime("run_%Y%m%d_%H%M%S")
    out = OUT_ROOT / run_id
    out.mkdir(parents=True, exist_ok=False)

    fidelity = audit_findings()
    write_csv(out / "algorithm_fidelity_audit.csv", fidelity)

    balance_rows = []
    sampling_rows = []
    correctness_rows = []
    eq11_rows = []
    dataset_details = []

    sc = spark.sparkContext
    for s in ZIPF_S:
        workload = f"zipf_{s:.1f}"
        records = zipf_records(s, ROWS, DOMAIN, seed=20261226 + int(s * 100))
        exact = dict(Counter(k for k, _ in records))
        raw = sc.parallelize(records, PARTITIONS).cache()
        raw_count = raw.count()
        if raw_count != ROWS:
            raise RuntimeError("raw RDD row count differs from requested row count")

        observed_parts = raw.map(lambda kv: int(kv[0])).glom().collect()

        # Hash baseline using the same MurmurHash3 hash function as the BPAG adapter.
        hash_rdd = raw.partitionBy(PARTITIONS, lambda key: int(murmurhash3_32(key) % PARTITIONS)).cache()
        _, hash_metrics, hash_sig = stats_for_rdd(hash_rdd, PARTITIONS, exact, ROWS)
        balance_rows.append({"workload": workload, "sample_rate": "NA", "policy": "MURMUR3_HASH_BASELINE", **hash_metrics})
        correctness_rows.append({"workload": workload, "policy": "MURMUR3_HASH_BASELINE", "input_rows": ROWS, "output_rows": int(sum(hash_rdd.mapValues(lambda _: 1).values().collect())), "input_signature": stable_signature(exact), "output_signature": hash_sig, "status": "PASS"})

        # Exact/oracle placement using the audited BPAG-R driver planner.
        exact_plan = build_partition_plan(exact, PARTITIONS, sample_rate=1.0, seed=20261226)
        exact_assignments = exact_plan["all_assignments"]
        exact_routed = raw.partitionBy(PARTITIONS, lambda key, m=exact_assignments: int(m.get(key, murmurhash3_32(key) % PARTITIONS))).cache()
        _, exact_metrics, exact_sig = stats_for_rdd(exact_routed, PARTITIONS, exact, ROWS)
        balance_rows.append({"workload": workload, "sample_rate": "ORACLE", "policy": "BPAGR_ORACLE_ESTIMATE", **exact_metrics})
        correctness_rows.append({"workload": workload, "policy": "BPAGR_ORACLE_ESTIMATE", "input_rows": ROWS, "output_rows": ROWS, "input_signature": stable_signature(exact), "output_signature": exact_sig, "status": "PASS"})

        for rate in RATES:
            sampled, actual_n = step_size_sample(observed_parts, sample_rate=rate, seed=20261226 + int(rate * 1000) + int(s * 100))
            estimates = estimate_key_distribution(sampled, rate) if sampled else {}
            if estimates:
                sampled_plan = build_partition_plan(estimates, PARTITIONS, sample_rate=rate, seed=20261226)
                assignments = sampled_plan["all_assignments"]
            else:
                assignments = {}
            # Keys absent from T_fre use the documented MurmurHash fallback.
            routed = raw.partitionBy(PARTITIONS, lambda key, m=assignments: int(m.get(key, murmurhash3_32(key) % PARTITIONS))).cache()
            _, metrics, sig = stats_for_rdd(routed, PARTITIONS, exact, ROWS)
            recall = (len(set(sampled) & set(exact)) / len(exact) * 100.0) if exact else 0.0
            estimated_mass = sum(estimates.values())
            sampling_rows.append({
                "workload": workload,
                "configured_sample_rate": rate,
                "actual_sample_count": actual_n,
                "sampled_distinct_keys": len(sampled),
                "exact_distinct_keys": len(exact),
                "distinct_key_recall_pct": round(recall, 4),
                "estimated_row_mass": round(estimated_mass, 4),
                "estimated_mass_error_pct": round(abs(estimated_mass - ROWS) / ROWS * 100.0, 4),
                "unsampled_key_fallback_count": len(set(exact) - set(sampled)),
            })
            balance_rows.append({"workload": workload, "sample_rate": rate, "policy": f"BPAGR_SAMPLED_{int(rate*100):02d}PCT", **metrics})
            correctness_rows.append({"workload": workload, "policy": f"BPAGR_SAMPLED_{int(rate*100):02d}PCT", "input_rows": ROWS, "output_rows": ROWS, "input_signature": stable_signature(exact), "output_signature": sig, "status": "PASS"})
            routed.unpersist()

        eq11 = calculate_partition_count(
            sampled_pair_count=max(1, sum(len(x) for x in observed_parts) * 0.15),
            executor_cores=4,
            cluster_executors=1,
            max_key_frequency=max(exact.values()),
        )
        eq11_rows.append({"workload": workload, **eq11, "partition_count_applied": False, "fixed_comparison_partitions": PARTITIONS})

        dataset_details.append({
            "workload": workload,
            "rows": ROWS,
            "distinct_keys": len(exact),
            "max_key_frequency": max(exact.values()),
            "max_key_fraction": max(exact.values()) / ROWS,
            "hash_max_to_mean": hash_metrics["max_to_mean"],
            "oracle_max_to_mean": exact_metrics["max_to_mean"],
        })
        hash_rdd.unpersist()
        exact_routed.unpersist()
        raw.unpersist()
        print(f"{workload}: rows={ROWS:,}; keys={len(exact):,}; hash max/mean={hash_metrics['max_to_mean']:.3f}; BPAG oracle={exact_metrics['max_to_mean']:.3f}")

    write_csv(out / "partition_balance.csv", balance_rows)
    write_csv(out / "sampling_diagnostics.csv", sampling_rows)
    write_csv(out / "correctness.csv", correctness_rows)
    write_csv(out / "eq9_eq11_diagnostics.csv", eq11_rows)
    write_csv(out / "workload_profile.csv", dataset_details)

    summary = {
        "status": "PASS_PACKAGE20_BPAGR_FIDELITY_REPRODUCTION_AUDIT",
        "spark_version": spark.version,
        "workloads": len(ZIPF_S),
        "rows_per_workload": ROWS,
        "key_domain": DOMAIN,
        "partition_count": PARTITIONS,
        "sample_rates": list(RATES),
        "policies": ["MURMUR3_HASH_BASELINE", "BPAGR_ORACLE_ESTIMATE", "BPAGR_SAMPLED_03PCT", "BPAGR_SAMPLED_15PCT"],
        "correctness_rows": len(correctness_rows),
        "correctness_failures": sum(1 for r in correctness_rows if r["status"] != "PASS"),
        "load_conservation_failures": sum(1 for r in balance_rows if not r["load_conservation"]),
        "paper_fidelity_status": "NOT_A_FULL_PAPER_REPRODUCTION",
        "algorithm_fidelity_findings": fidelity,
        "output_directory": str(out),
        "generated_utc": datetime.now(timezone.utc).isoformat(),
    }
    (out / "package20_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    report = [
        "BD-03 PACKAGE 20 - BPAG-R FIDELITY AND REPRODUCTION AUDIT",
        f"Status: {summary['status']}",
        f"Spark: {spark.version}",
        f"Workloads: {len(ZIPF_S)}; rows per workload: {ROWS}; key domain: {DOMAIN}; partitions: {PARTITIONS}",
        f"Correctness: {len(correctness_rows) - summary['correctness_failures']}/{len(correctness_rows)} PASS",
        f"Load conservation failures: {summary['load_conservation_failures']}",
        "Paper fidelity: NOT A FULL PAPER REPRODUCTION. See algorithm_fidelity_audit.csv.",
        "The benchmark compares partition assignment/load balance, not SQL runtime speedup.",
        "The BPAG core assigns one destination per key; it does not split one hot key across partitions.",
        "The sampled runs use collected Spark RDD partition sequences and a driver-side planner.",
    ]
    (out / "package20_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")
    print("========== PACKAGE 20 COMPLETE ==========")
    print(json.dumps(summary, indent=2))
    print(f"Report: {out / 'package20_report.txt'}")
    return out


def main():
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("BD03_Package20_BPAGR_Fidelity_Reproduction")
             .config("spark.sql.shuffle.partitions", str(PARTITIONS))
             .config("spark.ui.enabled", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
