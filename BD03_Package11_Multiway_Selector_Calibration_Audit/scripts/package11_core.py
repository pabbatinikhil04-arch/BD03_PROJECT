"""Core calculations for BD-03 Package 11 selector calibration audit.

This package performs a retrospective empirical policy audit over Package 10.
It deliberately does not train or claim to validate a predictive selector from
only three bounded JOB workload classes.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

REQUIRED_STRATEGIES = {"DEFAULT", "AQE", "BROADCAST", "REPARTITION", "SALTED"}


def positive_float(value, field_name: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} must be numeric: {value!r}") from exc
    if not math.isfinite(number) or number <= 0:
        raise ValueError(f"{field_name} must be finite and > 0: {value!r}")
    return number


def read_csv(path: Path) -> List[dict]:
    if not path.is_file():
        raise FileNotFoundError(path)
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        return list(csv.DictReader(handle))


def write_csv(path: Path, fieldnames: List[str], rows: Iterable[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def load_and_validate(package10_run: Path) -> Tuple[dict, List[dict], Dict[Tuple[str, str], dict]]:
    summary_path = package10_run / "package10_summary.json"
    if not summary_path.is_file():
        raise FileNotFoundError(f"Missing Package 10 summary: {summary_path}")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    if summary.get("status") != "PASS_JOB_MULTIWAY_JOIN_GROUPBY_BENCHMARK":
        raise ValueError("Package 10 summary does not report a successful benchmark")
    benchmark = read_csv(package10_run / "multiway_benchmark_summary.csv")
    correctness = read_csv(package10_run / "multiway_correctness_validation.csv")
    if not benchmark or not correctness:
        raise ValueError("Package 10 benchmark or correctness CSV is empty")

    correct_map: Dict[Tuple[str, str], dict] = {}
    for row in correctness:
        key = (row.get("workload", ""), row.get("strategy", ""))
        if key in correct_map:
            raise ValueError(f"Duplicate correctness row: {key}")
        correct_map[key] = row

    seen = set()
    normalized = []
    for row in benchmark:
        workload, strategy = row.get("workload", ""), row.get("strategy", "")
        key = (workload, strategy)
        if not workload or strategy not in REQUIRED_STRATEGIES:
            raise ValueError(f"Unexpected workload/strategy row: {key}")
        if key in seen:
            raise ValueError(f"Duplicate benchmark row: {key}")
        seen.add(key)
        runtime = positive_float(row.get("median_runtime_seconds"), "median_runtime_seconds")
        runs = int(row.get("measured_runs", "0"))
        groups = int(row.get("output_groups", "0"))
        if runs < 1 or groups < 0:
            raise ValueError(f"Invalid measured_runs/output_groups for {key}")
        q1 = positive_float(row.get("q1_seconds"), "q1_seconds")
        q3 = positive_float(row.get("q3_seconds"), "q3_seconds")
        if q1 > q3:
            raise ValueError(f"Q1 > Q3 for {key}")
        check = correct_map.get(key)
        if not check or check.get("correctness") != "PASS":
            raise ValueError(f"Missing or failed correctness validation for {key}")
        if int(check.get("mismatched_groups", "-1")) != 0:
            raise ValueError(f"Nonzero correctness mismatches for {key}")
        normalized.append({
            "workload": workload,
            "strategy": strategy,
            "measured_runs": runs,
            "median_runtime_seconds": runtime,
            "q1_seconds": q1,
            "q3_seconds": q3,
            "output_groups": groups,
            "all_correct": True,
            "output_checksum": row.get("output_checksum", ""),
        })
    if seen != set(correct_map):
        missing = sorted(seen - set(correct_map))
        extra = sorted(set(correct_map) - seen)
        raise ValueError(f"Benchmark/correctness key mismatch; missing={missing}; extra={extra}")
    workloads = sorted({r["workload"] for r in normalized})
    if len(workloads) < 2:
        raise ValueError("At least two workload classes are required for policy audit")
    for workload in workloads:
        strategies = {r["strategy"] for r in normalized if r["workload"] == workload}
        if strategies != REQUIRED_STRATEGIES:
            raise ValueError(f"Workload {workload} has strategies {sorted(strategies)}, expected {sorted(REQUIRED_STRATEGIES)}")
    return summary, normalized, correct_map


def audit_results(summary: dict, rows: List[dict]) -> dict:
    by_workload: Dict[str, List[dict]] = {}
    for row in rows:
        by_workload.setdefault(row["workload"], []).append(row)

    decision_rows = []
    training_rows = []
    winners = {}
    policy_regrets: Dict[str, List[float]] = {s: [] for s in sorted(REQUIRED_STRATEGIES)}
    policy_wins: Dict[str, int] = {s: 0 for s in sorted(REQUIRED_STRATEGIES)}
    policy_within10: Dict[str, int] = {s: 0 for s in sorted(REQUIRED_STRATEGIES)}

    for workload in sorted(by_workload):
        entries = by_workload[workload]
        best_time = min(r["median_runtime_seconds"] for r in entries)
        best_rows = [r for r in entries if math.isclose(r["median_runtime_seconds"], best_time, rel_tol=1e-12, abs_tol=1e-12)]
        winner = sorted(r["strategy"] for r in best_rows)[0]
        winners[workload] = winner
        example = entries[0]
        arity = 3 if workload.startswith("3WAY") else 4 if workload.startswith("4WAY") else 0
        group_key = workload.split("_", 1)[1] if "_" in workload else workload
        decision = {
            "workload": workload,
            "join_arity": arity,
            "group_by_key": group_key,
            "output_groups": example["output_groups"],
            "empirical_winner": winner,
            "best_median_seconds": best_time,
        }
        for strategy in sorted(REQUIRED_STRATEGIES):
            item = next(r for r in entries if r["strategy"] == strategy)
            regret = item["median_runtime_seconds"] / best_time - 1.0
            decision[f"{strategy.lower()}_median_seconds"] = item["median_runtime_seconds"]
            decision[f"{strategy.lower()}_regret_pct"] = regret * 100.0
            policy_regrets[strategy].append(regret)
            if strategy == winner:
                policy_wins[strategy] += 1
            if regret <= 0.10 + 1e-12:
                policy_within10[strategy] += 1
            training_rows.append({
                "workload": workload,
                "join_arity": arity,
                "group_by_key": group_key,
                "output_groups": item["output_groups"],
                "strategy": strategy,
                "median_runtime_seconds": item["median_runtime_seconds"],
                "q1_seconds": item["q1_seconds"],
                "q3_seconds": item["q3_seconds"],
                "relative_regret_pct": round(regret * 100.0, 6),
                "is_empirical_winner": strategy == winner,
                "correctness": "PASS",
                "evidence_type": "PACKAGE10_BOUNDED_JOB_MEDIAN",
            })
        decision_rows.append(decision)

    policy_rows = []
    n = len(by_workload)
    for strategy in sorted(REQUIRED_STRATEGIES):
        regrets = sorted(policy_regrets[strategy])
        mean_regret = sum(regrets) / n
        median_regret = regrets[n // 2] if n % 2 else (regrets[n // 2 - 1] + regrets[n // 2]) / 2
        policy_rows.append({
            "fixed_policy": strategy,
            "workload_count": n,
            "exact_wins": policy_wins[strategy],
            "exact_winner_accuracy_pct": 100.0 * policy_wins[strategy] / n,
            "within_10pct_count": policy_within10[strategy],
            "within_10pct_pct": 100.0 * policy_within10[strategy] / n,
            "mean_regret_pct": 100.0 * mean_regret,
            "median_regret_pct": 100.0 * median_regret,
            "max_regret_pct": 100.0 * max(regrets),
            "evaluation_note": "Retrospective fixed-policy comparison; not a trained selector.",
        })

    return {
        "workloads": sorted(by_workload),
        "winners": winners,
        "decision_rows": decision_rows,
        "training_rows": training_rows,
        "policy_rows": policy_rows,
        "observation_count": len(rows),
        "workload_count": n,
        "correctness_pass_count": len(rows),
        "correctness_fail_count": 0,
        "summary_source": summary,
    }


def main(project_root: Path, package10_run: Path | None = None) -> Path:
    project_root = project_root.resolve()
    package10_root = project_root / "results" / "job_multiway_groupby_v1"
    if package10_run is None:
        candidates = sorted(p for p in package10_root.glob("run_*") if p.is_dir())
        candidates = [p for p in candidates if (p / "package10_summary.json").is_file()]
        if not candidates:
            raise FileNotFoundError(f"No completed Package 10 run found under {package10_root}")
        package10_run = candidates[-1]
    else:
        package10_run = package10_run.resolve()

    summary, rows, _ = load_and_validate(package10_run)
    audited = audit_results(summary, rows)
    output_root = project_root / "results" / "package11_selector_calibration_v1"
    output_root.mkdir(parents=True, exist_ok=True)
    from datetime import datetime, timezone
    run_id = datetime.now(timezone.utc).strftime("run_%Y%m%d_%H%M%S")
    out = output_root / run_id
    suffix = 1
    while out.exists():
        out = output_root / f"{run_id}_{suffix}"
        suffix += 1
    out.mkdir(parents=True)

    write_csv(out / "selector_training_dataset.csv", [
        "workload", "join_arity", "group_by_key", "output_groups", "strategy",
        "median_runtime_seconds", "q1_seconds", "q3_seconds", "relative_regret_pct",
        "is_empirical_winner", "correctness", "evidence_type",
    ], audited["training_rows"])
    decision_fields = list(audited["decision_rows"][0].keys())
    write_csv(out / "workload_empirical_decisions.csv", decision_fields, audited["decision_rows"])
    write_csv(out / "fixed_policy_regret_summary.csv", list(audited["policy_rows"][0].keys()), audited["policy_rows"])

    limitations = [
        {"area": "Sample size", "finding": f"Only {audited['workload_count']} bounded JOB workload classes are present.", "implication": "Insufficient for a defensible learned selector or generalization claim."},
        {"area": "Features", "finding": "This package has workload labels, join arity, grouping key, output group count and measured strategy medians.", "implication": "Operator-level shuffle bytes, executor CPU, peak memory and broadcast payload measurements are not supplied by Package 10 summary."},
        {"area": "Evaluation", "finding": "Fixed policies are evaluated retrospectively against per-workload empirical winners.", "implication": "Do not present this as held-out model accuracy or nested cross-validation."},
        {"area": "Integration", "finding": "Package 10 is a bounded single-node PySpark prototype.", "implication": "Catalyst/JVM rule and multi-node validation remain outstanding."},
        {"area": "Strategy coverage", "finding": "Package 10 compares DEFAULT, AQE, BROADCAST, REPARTITION and SALTED.", "implication": "This dataset does not contain a faithful BPAG-R strategy timing row."},
        {"area": "Scale", "finding": "The benchmark uses 10 selected safe movie IDs with bounded 3-way/4-way row estimates.", "implication": "Not representative of full JOB-scale multiway performance."},
    ]
    write_csv(out / "selector_calibration_limitations.csv", ["area", "finding", "implication"], limitations)

    default_policy = next(r for r in audited["policy_rows"] if r["fixed_policy"] == "DEFAULT")
    aqe_policy = next(r for r in audited["policy_rows"] if r["fixed_policy"] == "AQE")
    summary_out = {
        "status": "PASS_PACKAGE11_SELECTOR_CALIBRATION_AUDIT",
        "input_package10_run": str(package10_run),
        "spark_version": summary.get("spark_version"),
        "workload_count": audited["workload_count"],
        "strategy_observation_count": audited["observation_count"],
        "correctness_pass_count": audited["correctness_pass_count"],
        "correctness_fail_count": audited["correctness_fail_count"],
        "empirical_winners": audited["winners"],
        "default_policy_exact_winner_accuracy_pct": default_policy["exact_winner_accuracy_pct"],
        "default_policy_within_10pct_pct": default_policy["within_10pct_pct"],
        "aqe_policy_exact_winner_accuracy_pct": aqe_policy["exact_winner_accuracy_pct"],
        "aqe_policy_within_10pct_pct": aqe_policy["within_10pct_pct"],
        "trained_selector_created": False,
        "reason_no_trained_selector": "Only three bounded workload classes; current observations are insufficient for credible held-out selector calibration.",
        "bpagr_covered_in_package10": False,
        "catalyst_or_jvm_integration": False,
        "multi_node_validation": False,
        "output_directory": str(out),
    }
    (out / "package11_summary.json").write_text(json.dumps(summary_out, indent=2), encoding="utf-8")

    lines = [
        "BD-03 PACKAGE 11 — MULTIWAY SELECTOR CALIBRATION AUDIT",
        "======================================================",
        f"Input Package 10 run: {package10_run}",
        f"Spark version: {summary_out['spark_version']}",
        f"Workload classes: {audited['workload_count']}",
        f"Strategy observations: {audited['observation_count']}",
        f"Correctness: {audited['correctness_pass_count']} PASS; {audited['correctness_fail_count']} FAIL",
        "",
        "EMPIRICAL WINNERS (lowest measured median per workload)",
    ]
    for workload, winner in audited["winners"].items():
        lines.append(f"  {workload}: {winner}")
    lines += [
        "",
        "FIXED-POLICY AUDIT",
        f"  Always DEFAULT: exact winner {default_policy['exact_winner_accuracy_pct']:.1f}%; within 10% {default_policy['within_10pct_pct']:.1f}%; mean regret {default_policy['mean_regret_pct']:.2f}%.",
        f"  Always AQE:     exact winner {aqe_policy['exact_winner_accuracy_pct']:.1f}%; within 10% {aqe_policy['within_10pct_pct']:.1f}%; mean regret {aqe_policy['mean_regret_pct']:.2f}%.",
        "",
        "INTERPRETATION",
        "These are retrospective fixed-policy comparisons on three bounded JOB workload classes.",
        "They are NOT a learned selector, held-out accuracy, nested cross-validation, or statistically generalizable result.",
        "No BPAG-R timing row is present in Package 10. Catalyst/JVM and multi-node validation are not covered.",
        "See selector_calibration_limitations.csv before using these results in the report.",
    ]
    (out / "package11_report.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return out


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Audit Package 10 results for selector calibration readiness.")
    parser.add_argument("--project-root", default=".")
    parser.add_argument("--package10-run", default=None)
    args = parser.parse_args()
    selected = Path(args.package10_run) if args.package10_run else None
    output = main(Path(args.project_root), selected)
    print("========== PACKAGE 11 COMPLETE ==========")
    print(f"Output: {output}")
    print((output / "package11_report.txt").read_text(encoding="utf-8"))
