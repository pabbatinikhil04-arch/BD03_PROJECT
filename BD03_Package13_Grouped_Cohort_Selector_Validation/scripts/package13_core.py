"""Core, dependency-free validation logic for BD-03 Package 13."""
from __future__ import annotations

import csv
import math
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

STRATEGIES = ("DEFAULT", "AQE", "BROADCAST", "REPARTITION", "SALTED")
REQUIRED_COHORTS = ("LOW_EXPANSION", "MID_EXPANSION", "HIGH_EXPANSION")


def read_csv(path: Path) -> List[dict]:
    if not path.is_file():
        raise FileNotFoundError(f"Required input CSV not found: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def as_float(value, label: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{label} must be numeric: {value!r}") from exc
    if not math.isfinite(number) or number <= 0:
        raise ValueError(f"{label} must be finite and positive: {value!r}")
    return number


def validate_inputs(summary: dict, features: List[dict], benchmark: List[dict], correctness: List[dict]) -> None:
    if summary.get("status") != "PASS_PACKAGE12_EXPANDED_JOB_WORKLOAD_MATRIX":
        raise ValueError("Package 12 summary status is not PASS")
    if summary.get("workload_instance_count") != 18:
        raise ValueError("Expected 18 Package 12 workload instances")
    if summary.get("benchmark_summary_rows") != 90 or summary.get("correctness_rows") != 90:
        raise ValueError("Package 12 summary must report 90 benchmark and correctness rows")
    if summary.get("correctness_failures") != 0 or summary.get("invalid_timer_rows") != 0:
        raise ValueError("Package 12 summary reports correctness failures or invalid timers")
    if len(features) != 18 or len(benchmark) != 90 or len(correctness) != 90:
        raise ValueError(f"Unexpected artifact row counts: features={len(features)}, benchmark={len(benchmark)}, correctness={len(correctness)}")

    feature_workloads = {r.get("workload") for r in features}
    if len(feature_workloads) != 18 or None in feature_workloads:
        raise ValueError("Feature table must contain 18 unique workload identifiers")
    cohorts = {r.get("cohort") for r in features}
    if cohorts != set(REQUIRED_COHORTS):
        raise ValueError(f"Unexpected cohort set: {sorted(cohorts)}")

    grouped = defaultdict(set)
    for row in benchmark:
        workload = row.get("workload")
        strategy = row.get("strategy")
        if workload not in feature_workloads:
            raise ValueError(f"Benchmark references unknown workload: {workload}")
        if strategy not in STRATEGIES:
            raise ValueError(f"Unexpected strategy: {strategy}")
        if strategy in grouped[workload]:
            raise ValueError(f"Duplicate strategy row: {workload}/{strategy}")
        grouped[workload].add(strategy)
        if int(row.get("measured_runs", 0)) != 5:
            raise ValueError(f"Expected five measured runs: {workload}/{strategy}")
        as_float(row.get("median_runtime_seconds"), f"median runtime {workload}/{strategy}")
        if str(row.get("all_correct", "")).lower() not in ("true", "1", "yes"):
            raise ValueError(f"Benchmark row not marked correct: {workload}/{strategy}")
    for workload in feature_workloads:
        if grouped[workload] != set(STRATEGIES):
            raise ValueError(f"Incomplete strategy set for {workload}: {sorted(grouped[workload])}")

    correct_keys = set()
    for row in correctness:
        key = (row.get("workload"), row.get("strategy"))
        if key in correct_keys:
            raise ValueError(f"Duplicate correctness row: {key}")
        correct_keys.add(key)
        if row.get("correctness") != "PASS" or int(row.get("mismatched_groups", -1)) != 0:
            raise ValueError(f"Correctness failure in Package 12 artifacts: {key}")
        if row.get("reference_checksum") != row.get("candidate_checksum"):
            raise ValueError(f"Checksum mismatch in Package 12 artifacts: {key}")
    if len(correct_keys) != 90:
        raise ValueError(f"Expected 90 unique correctness records, got {len(correct_keys)}")


def build_workload_rows(features: List[dict], benchmark: List[dict]) -> List[dict]:
    by_workload = defaultdict(dict)
    for row in benchmark:
        by_workload[row["workload"]][row["strategy"]] = as_float(row["median_runtime_seconds"], "median runtime")

    result = []
    for feature in sorted(features, key=lambda r: r["workload"]):
        workload = feature["workload"]
        times = by_workload[workload]
        best = min(times.values())
        winners = sorted(s for s, t in times.items() if math.isclose(t, best, rel_tol=1e-12, abs_tol=1e-12))
        row = dict(feature)
        row["empirical_winner"] = ";".join(winners)
        row["best_median_seconds"] = f"{best:.12g}"
        row["winner_count"] = str(len(winners))
        for strategy in STRATEGIES:
            row[f"{strategy.lower()}_median_seconds"] = f"{times[strategy]:.12g}"
            row[f"{strategy.lower()}_regret_pct"] = f"{(times[strategy] / best - 1.0) * 100.0:.8f}"
        result.append(row)
    return result


def policy_metrics(workload_rows: List[dict], strategy: str) -> dict:
    regrets = [float(r[f"{strategy.lower()}_regret_pct"]) for r in workload_rows]
    exact = sum(strategy in r["empirical_winner"].split(";") for r in workload_rows)
    within = sum(v <= 10.0 + 1e-9 for v in regrets)
    n = len(regrets)
    return {
        "strategy": strategy,
        "workload_count": n,
        "exact_wins": exact,
        "exact_winner_accuracy_pct": 100.0 * exact / n if n else 0.0,
        "within_10pct_count": within,
        "within_10pct_pct": 100.0 * within / n if n else 0.0,
        "mean_regret_pct": statistics.mean(regrets) if n else 0.0,
        "median_regret_pct": statistics.median(regrets) if n else 0.0,
        "max_regret_pct": max(regrets) if n else 0.0,
    }


def grouped_loco(workload_rows: List[dict]) -> Tuple[List[dict], List[dict]]:
    """Leave one whole expansion cohort out; choose one global policy on train cohorts."""
    predictions = []
    folds = []
    cohorts = sorted({r["cohort"] for r in workload_rows})
    for held_out in cohorts:
        train = [r for r in workload_rows if r["cohort"] != held_out]
        test = [r for r in workload_rows if r["cohort"] == held_out]
        train_scores = {
            s: statistics.mean(float(r[f"{s.lower()}_regret_pct"]) for r in train)
            for s in STRATEGIES
        }
        selected = min(STRATEGIES, key=lambda s: (train_scores[s], STRATEGIES.index(s)))
        test_regrets = []
        exact = 0
        within = 0
        for row in test:
            regret = float(row[f"{selected.lower()}_regret_pct"])
            is_exact = selected in row["empirical_winner"].split(";")
            is_within = regret <= 10.0 + 1e-9
            exact += int(is_exact)
            within += int(is_within)
            test_regrets.append(regret)
            predictions.append({
                "held_out_cohort": held_out,
                "workload": row["workload"],
                "actual_empirical_winner": row["empirical_winner"],
                "selected_policy_from_training": selected,
                "selected_policy_median_seconds": row[f"{selected.lower()}_median_seconds"],
                "best_median_seconds": row["best_median_seconds"],
                "regret_pct": f"{regret:.8f}",
                "exact_winner": str(is_exact).lower(),
                "within_10pct": str(is_within).lower(),
            })
        folds.append({
            "held_out_cohort": held_out,
            "train_workload_count": len(train),
            "test_workload_count": len(test),
            "selected_policy": selected,
            "training_mean_regret_pct": f"{train_scores[selected]:.8f}",
            "test_exact_wins": exact,
            "test_exact_winner_accuracy_pct": f"{100.0 * exact / len(test):.4f}",
            "test_within_10pct_count": within,
            "test_within_10pct_pct": f"{100.0 * within / len(test):.4f}",
            "test_mean_regret_pct": f"{statistics.mean(test_regrets):.8f}",
            "test_max_regret_pct": f"{max(test_regrets):.8f}",
        })
    return folds, predictions


def write_csv(path: Path, rows: List[dict]) -> None:
    if not rows:
        raise ValueError(f"Refusing to write empty CSV: {path}")
    fieldnames = list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
