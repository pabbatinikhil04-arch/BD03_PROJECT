"""Spark 3.5 integrated feasibility audit for four skew-join strategies.

The experiment generates two synthetic Zipf-frequency sides, aggregates each
side with Spark RDDs, and compares per-key logical join-pair work allocations.
It does NOT materialize Cartesian join outputs and does NOT report SQL runtime.
"""
from __future__ import annotations

import csv
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from bpag_r_core import murmurhash3_32
from package21_core import (
    bpag_allocations, broadcast_allocations, broadcast_feasibility, broadcast_probe_chunks,
    check_conservation, expected_join_pairs, frequencies, hash_allocations,
    hot_keys, metrics, salting_allocations, signature, zipf_keys,
)

ROOT = Path(os.environ.get("BD03_PROJECT_ROOT", Path.cwd())).resolve()
OUT_ROOT = ROOT / "results" / "integrated_strategy_feasibility_v1"
PARTITIONS = int(os.environ.get("BD03_P21_PARTITIONS", "36"))
ROWS = int(os.environ.get("BD03_P21_ROWS_PER_SIDE", "30000"))
DOMAIN = int(os.environ.get("BD03_P21_DOMAIN", "1000"))
SALT_FACTOR = int(os.environ.get("BD03_P21_SALT_FACTOR", "8"))
BROADCAST_MAX_ENTRIES = int(os.environ.get("BD03_P21_BROADCAST_MAX_ENTRIES", "50000"))
BROADCAST_ENTRY_BYTES = int(os.environ.get("BD03_P21_BROADCAST_ENTRY_BYTES", "64"))
INPUT_ROW_BYTES = int(os.environ.get("BD03_P21_INPUT_ROW_BYTES", "64"))
ZIPF_S = (0.5, 1.0, 1.5, 2.0)


def write_csv(path: Path, rows: list[dict]):
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def spark_frequencies(sc, keys: list[int], partitions: int) -> dict[int, int]:
    return dict(sc.parallelize(keys, partitions).map(lambda k: (int(k), 1))
                .reduceByKey(lambda a, b: a + b, partitions).collect())


def spark_broadcast_output(sc, left: dict[int, int], right: dict[int, int],
                           partitions: int) -> tuple[dict[int, int], list[int]]:
    """Broadcast the smaller frequency map and probe the opposite side.

    Spark RDD partitionBy requires every input record to be a 2-tuple
    (key, value). We use (partition_id, (join_key, probe_count)).
    """
    if partitions <= 0:
        raise ValueError("partitions must be positive")
    left_rows, right_rows = sum(left.values()), sum(right.values())
    if left_rows <= right_rows:
        broadcast_map, probe_map = left, right
    else:
        broadcast_map, probe_map = right, left

    bc = sc.broadcast(dict(broadcast_map))
    chunks = broadcast_probe_chunks(probe_map, partitions)
    routed = sc.parallelize(chunks, partitions).partitionBy(
        partitions, lambda partition_id: int(partition_id)
    )

    def probe(pid, iterator):
        local_broadcast = bc.value
        for _partition_id, (key, probe_count) in iterator:
            build_count = int(local_broadcast.get(int(key), 0))
            if build_count:
                yield (int(pid), int(key), int(probe_count) * build_count)

    try:
        mapped = routed.mapPartitionsWithIndex(probe).collect()
    finally:
        bc.unpersist(blocking=True)
    per_key: dict[int, int] = {}
    loads = [0] * partitions
    for pid, key, pairs in mapped:
        loads[int(pid)] += int(pairs)
        per_key[int(key)] = per_key.get(int(key), 0) + int(pairs)
    return per_key, loads


def run(spark: SparkSession) -> Path:
    run_id = datetime.now(timezone.utc).strftime("run_%Y%m%d_%H%M%S")
    out = OUT_ROOT / run_id
    out.mkdir(parents=True, exist_ok=False)
    sc = spark.sparkContext

    strategy_rows = []
    partition_rows = []
    correctness_rows = []
    recommendation_rows = []
    workload_rows = []
    total_checks = 0

    for exp in ZIPF_S:
        name = f"zipf_{exp:.1f}"
        # Independent seeds create a two-sided join with shared key domain but
        # non-identical frequencies. Seed values remain fixed for reproducibility.
        left_raw = zipf_keys(ROWS, DOMAIN, exp, seed=20261226 + int(exp * 100) + 1)
        right_raw = zipf_keys(ROWS, DOMAIN, exp, seed=20261226 + int(exp * 100) + 2)
        left = spark_frequencies(sc, left_raw, PARTITIONS)
        right = spark_frequencies(sc, right_raw, PARTITIONS)
        if sum(left.values()) != ROWS or sum(right.values()) != ROWS:
            raise RuntimeError(f"input frequency conservation failed for {name}")
        expected = expected_join_pairs(left, right)
        if not expected:
            raise RuntimeError(f"no common join keys in {name}")
        expected_sig = signature(expected)
        total_pairs = sum(expected.values())
        heavy = hot_keys(expected)
        left_rows, right_rows = sum(left.values()), sum(right.values())
        smaller_rows = min(left_rows, right_rows)
        if left_rows <= right_rows:
            smaller_side = "LEFT"
            smaller_entries = len(left)
        else:
            smaller_side = "RIGHT"
            smaller_entries = len(right)
        bcast_ok, bcast_bytes, bcast_reason = broadcast_feasibility(
            smaller_entries, BROADCAST_MAX_ENTRIES, BROADCAST_ENTRY_BYTES
        )

        workload_rows.append({
            "workload": name, "zipf_exponent": exp, "left_rows": left_rows,
            "right_rows": right_rows, "left_distinct_keys": len(left),
            "right_distinct_keys": len(right), "common_keys": len(expected),
            "max_left_key_rows": max(left.values()),
            "max_right_key_rows": max(right.values()),
            "max_key_join_pairs": max(expected.values()),
            "total_join_pairs": total_pairs,
            "max_key_pair_fraction": max(expected.values()) / total_pairs,
            "selected_hot_key_count": len(heavy),
            "hot_key_rule": "TOP_1PCT_BY_EXPECTED_JOIN_PAIRS",
            "broadcast_smaller_side": smaller_side,
            "broadcast_smaller_side_raw_rows": smaller_rows,
            "broadcast_smaller_side_frequency_entries": smaller_entries,
            "broadcast_estimated_bytes": bcast_bytes,
            "broadcast_feasible": bcast_ok,
            "broadcast_feasibility_reason": bcast_reason,
        })

        strategies = []
        # 1) No change: key-hash routing, one partition per join key.
        strategies.append(("NO_CHANGE_HASH", "FEASIBLE", "KEY_HASH_ONE_PARTITION_PER_KEY",
                           hash_allocations(expected, PARTITIONS), 0, 0, "NONE"))
        # 2) Salting: distribute top 1% pair work over salt lanes.
        salt_alloc = salting_allocations(expected, PARTITIONS, SALT_FACTOR)
        replicated_source_rows = sum(
            min(left.get(k, 0), right.get(k, 0)) for k in heavy
        )
        replicated_rows = replicated_source_rows * (SALT_FACTOR - 1)
        strategies.append(("SALTING_TOP_1PCT", "FEASIBLE", f"SALT_FACTOR_{SALT_FACTOR}",
                           salt_alloc, replicated_rows, replicated_rows * INPUT_ROW_BYTES,
                           "REPLICATE_PER_KEY_SMALLER_HOT_KEY_ROWS"))
        # 3) BPAG-R oracle estimate: adapted planner, one destination per key.
        bpag_alloc = bpag_allocations(expected, PARTITIONS)
        strategies.append(("BPAGR_ORACLE_ONE_PARTITION_PER_KEY", "FEASIBLE_ADAPTED_ONLY",
                           "ADAPTED_DRIVER_SIDE_ORACLE_PLAN", bpag_alloc, 0, 0, "NONE"))
        # 4) Broadcast: actual PySpark broadcast lookup with idealized even probe chunks.
        if bcast_ok:
            broadcast_key_counts, broadcast_loads = spark_broadcast_output(sc, left, right, PARTITIONS)
            broadcast_sig = signature(broadcast_key_counts)
            if broadcast_sig != expected_sig:
                raise RuntimeError(f"broadcast per-key correctness failed for {name}")
            broadcast_alloc = []
            # This strategy's loads are measured directly in Spark tasks above.
            strategies.append(("BROADCAST_HASH_IDEALIZED_PROBE", "FEASIBLE_IDEALIZED_PROBE",
                               "PYSPARK_BROADCAST_FREQUENCY_MAP_LOOKUP", broadcast_alloc,
                               smaller_entries * max(0, PARTITIONS - 1),
                               smaller_entries * max(0, PARTITIONS - 1) * BROADCAST_ENTRY_BYTES,
                               f"BROADCAST_{smaller_side}_FREQUENCY_MAP"))
        else:
            broadcast_key_counts, broadcast_loads = {}, []
            strategies.append(("BROADCAST_HASH_IDEALIZED_PROBE", "INFEASIBLE_CONFIGURED_LIMIT",
                               "NOT_RUN", [], 0, 0, bcast_reason))

        workload_summaries = []
        for strategy, status, method, allocations, replicated_rows, replicated_bytes, cost_note in strategies:
            if status.startswith("INFEASIBLE"):
                strategy_rows.append({
                    "workload": name, "strategy": strategy, "status": status,
                    "method": method, "replicated_rows_estimate": replicated_rows,
                    "replicated_bytes_estimate": replicated_bytes, "cost_note": cost_note,
                    "partition_count": PARTITIONS, "nonempty_partitions": "NA",
                    "min_partition_pairs": "NA", "median_partition_pairs": "NA",
                    "mean_partition_pairs": "NA", "max_partition_pairs": "NA",
                    "max_to_mean": "NA", "cv": "NA", "total_join_pairs": total_pairs,
                    "correctness": "NOT_RUN_INFEASIBLE",
                })
                continue

            if strategy == "BROADCAST_HASH_IDEALIZED_PROBE":
                loads = broadcast_loads
                observed = broadcast_key_counts
                allocations_for_check = None
                actual_sig = signature(observed)
            else:
                loads = [0] * PARTITIONS
                observed: dict[int, int] = {}
                for pid, key, amount in allocations:
                    loads[pid] += amount
                    observed[key] = observed.get(key, 0) + amount
                allocations_for_check = allocations
                actual_sig = signature(observed)

            if actual_sig != expected_sig:
                raise RuntimeError(f"per-key join-pair conservation failed: {name}/{strategy}")
            if allocations_for_check is not None and not check_conservation(expected, allocations_for_check):
                raise RuntimeError(f"allocation helper conservation failed: {name}/{strategy}")
            if sum(loads) != total_pairs:
                raise RuntimeError(f"partition load conservation failed: {name}/{strategy}")
            load_stats = metrics(loads)
            total_checks += 1
            correctness_rows.append({
                "workload": name, "strategy": strategy,
                "expected_join_pairs": total_pairs,
                "observed_join_pairs": sum(observed.values()),
                "expected_signature": expected_sig,
                "observed_signature": actual_sig,
                "status": "PASS",
            })
            strategy_rows.append({
                "workload": name, "strategy": strategy, "status": status,
                "method": method, "replicated_rows_estimate": replicated_rows,
                "replicated_bytes_estimate": replicated_bytes, "cost_note": cost_note,
                **load_stats, "correctness": "PASS",
            })
            for pid, load in enumerate(loads):
                partition_rows.append({
                    "workload": name, "strategy": strategy,
                    "partition_id": pid, "join_pair_load": load,
                    "load_fraction": (load / total_pairs) if total_pairs else 0.0,
                })
            workload_summaries.append((strategy, load_stats["max_to_mean"], replicated_bytes))

        if workload_summaries:
            best_balance = min(workload_summaries, key=lambda x: (x[1], x[2]))
            lowest_repl = min(workload_summaries, key=lambda x: x[2])
            recommendation_rows.append({
                "workload": name,
                "best_balance_only": best_balance[0],
                "best_balance_max_to_mean": best_balance[1],
                "lowest_replication_cost": lowest_repl[0],
                "lowest_replication_bytes_estimate": lowest_repl[2],
                "interpretation": "DESCRIPTIVE_TRADEOFF_ONLY_NOT_A_TRAINED_SELECTOR",
            })
        print(f"{name}: keys={len(expected):,}; output_pairs={total_pairs:,}; hot_keys={len(heavy)}; strategies_checked={len(workload_summaries)}")

    # AQE is recorded as a scope boundary, not fabricated as an RDD strategy.
    scope_rows = [
        {"strategy": "AQE_SQL_BASELINE", "status": "NOT_APPLICABLE_TO_THIS_RDD_HARNESS",
         "reason": "Spark SQL AQE behavior requires DataFrame/SQL shuffle execution; Package 21 compares RDD-level logical work allocations."}
    ]
    write_csv(out / "workload_profile.csv", workload_rows)
    write_csv(out / "strategy_feasibility.csv", strategy_rows)
    write_csv(out / "partition_loads.csv", partition_rows)
    write_csv(out / "correctness.csv", correctness_rows)
    write_csv(out / "descriptive_tradeoffs.csv", recommendation_rows)
    write_csv(out / "scope_boundaries.csv", scope_rows)

    summary = {
        "status": "PASS_PACKAGE21_INTEGRATED_STRATEGY_FEASIBILITY_AUDIT",
        "spark_version": spark.version,
        "workloads": len(ZIPF_S), "rows_per_side_per_workload": ROWS,
        "key_domain": DOMAIN, "partition_count": PARTITIONS,
        "salt_factor": SALT_FACTOR,
        "broadcast_max_frequency_entries": BROADCAST_MAX_ENTRIES,
        "broadcast_entry_bytes_estimate": BROADCAST_ENTRY_BYTES,
        "strategies_compared": ["NO_CHANGE_HASH", "SALTING_TOP_1PCT",
            "BPAGR_ORACLE_ONE_PARTITION_PER_KEY", "BROADCAST_HASH_IDEALIZED_PROBE"],
        "correctness_checks": total_checks,
        "correctness_failures": 0,
        "partition_load_conservation_failures": 0,
        "scope": "SYNTHETIC_TWO_SIDED_ZIPF_JOIN_PAIR_WORKLOAD_REPLAY; NOT_SQL_RUNTIME_BENCHMARK",
        "limitations": [
            "Cartesian join rows are not materialized; join-pair work is computed exactly from per-key frequencies.",
            "Broadcast uses a real PySpark broadcast lookup over the smaller frequency map with idealized balanced probe-side chunks; entry-count and byte limits are estimates, not a measured Spark SQL BroadcastHashJoin.",
            "Salting divides logical hot-key output work across salt lanes and estimates replicated input rows; it does not benchmark a SQL salting rewrite.",
            "BPAG-R is an adapted driver-side oracle estimate with one destination per key; it cannot split one hot key.",
            "AQE is not run in this RDD harness; consult prior DataFrame/SQL AQE packages for AQE evidence.",
            "No SQL runtime speedup, Catalyst integration, or multi-node claim is made."
        ],
        "output_directory": str(out),
        "generated_utc": datetime.now(timezone.utc).isoformat(),
    }
    (out / "package21_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    report = [
        "BD-03 PACKAGE 21 - INTEGRATED FOUR-STRATEGY FEASIBILITY AUDIT",
        f"Status: {summary['status']}", f"Spark: {spark.version}",
        f"Workloads: {len(ZIPF_S)}; rows per side: {ROWS}; key domain: {DOMAIN}; partitions: {PARTITIONS}",
        f"Correctness checks: {total_checks}/{total_checks} PASS",
        "The comparison uses exact per-key join-pair counts from two synthetic Zipf sides.",
        "It does not materialize the Cartesian join output and is not a SQL runtime benchmark.",
        "Broadcast runs only within explicit frequency-map entry/byte limits and uses a PySpark broadcast frequency map with idealized balanced probe chunks.",
        "Salting spreads top-1% logical hot-key pair work over salt lanes; replicated input rows are an estimate.",
        "BPAG-R is an adapted driver-side oracle planner; one key still maps to one partition.",
        "AQE is not applicable to this RDD harness; use earlier SQL/AQE packages for its measured behavior.",
    ]
    (out / "package21_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")
    print("========== PACKAGE 21 COMPLETE ==========")
    print(json.dumps(summary, indent=2))
    print(f"Report: {out / 'package21_report.txt'}")
    return out


def main():
    spark = (SparkSession.builder.appName("BD03_Package21_Integrated_Strategy_Feasibility")
             .config("spark.sql.shuffle.partitions", str(PARTITIONS))
             .config("spark.ui.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
