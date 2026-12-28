#!/usr/bin/env python3
"""Build grouped leave-one-cohort-out selector audit from Package 12 artifacts."""
from __future__ import annotations

import argparse
import json
import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from package13_core import (  # noqa: E402
    STRATEGIES, build_workload_rows, grouped_loco, policy_metrics, read_csv,
    validate_inputs, write_csv,
)


def latest_valid_run(results_root: Path) -> Path:
    candidates = sorted((p for p in results_root.glob("run_*") if p.is_dir()), reverse=True)
    for candidate in candidates:
        if all((candidate / name).is_file() for name in (
            "package12_summary.json", "workload_features.csv",
            "multiway_benchmark_summary.csv", "multiway_correctness_validation.csv"
        )):
            return candidate
    raise FileNotFoundError(f"No complete Package 12 run found under {results_root}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-run", type=Path, default=None, help="Explicit Package 12 run directory")
    args = parser.parse_args()
    project_root = Path(__file__).resolve().parents[2]
    input_root = args.input_run.resolve() if args.input_run else latest_valid_run(project_root / "results" / "job_expanded_multiway_v1")

    summary = json.loads((input_root / "package12_summary.json").read_text(encoding="utf-8"))
    features = read_csv(input_root / "workload_features.csv")
    benchmark = read_csv(input_root / "multiway_benchmark_summary.csv")
    correctness = read_csv(input_root / "multiway_correctness_validation.csv")
    validate_inputs(summary, features, benchmark, correctness)

    rows = build_workload_rows(features, benchmark)
    policy_rows = [policy_metrics(rows, s) for s in STRATEGIES]
    folds, predictions = grouped_loco(rows)
    total_predictions = len(predictions)
    cv_exact = sum(p["exact_winner"] == "true" for p in predictions)
    cv_within = sum(p["within_10pct"] == "true" for p in predictions)
    cv_regrets = [float(p["regret_pct"]) for p in predictions]
    selected_by_fold = {r["selected_policy"] for r in folds}

    cohort_rows = []
    for cohort in sorted({r["cohort"] for r in rows}):
        group = [r for r in rows if r["cohort"] == cohort]
        for strategy in STRATEGIES:
            m = policy_metrics(group, strategy)
            m["cohort"] = cohort
            cohort_rows.append(m)

    output_root = project_root / "results" / "package13_grouped_cohort_selector_v1"
    output_root.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(timezone.utc).strftime("run_%Y%m%d_%H%M%S")
    out = output_root / run_id
    suffix = 1
    while out.exists():
        out = output_root / f"{run_id}_{suffix}"
        suffix += 1
    out.mkdir(parents=True)

    write_csv(out / "selector_workload_dataset.csv", rows)
    write_csv(out / "fixed_policy_comparison.csv", policy_rows)
    write_csv(out / "cohort_policy_comparison.csv", cohort_rows)
    write_csv(out / "loco_fold_summary.csv", folds)
    write_csv(out / "loco_workload_predictions.csv", predictions)

    aqe = next(r for r in policy_rows if r["strategy"] == "AQE")
    summary_out = {
        "status": "PASS_PACKAGE13_GROUPED_COHORT_SELECTOR_VALIDATION",
        "input_package12_run": str(input_root),
        "input_package12_status": summary["status"],
        "workload_count": len(rows),
        "strategy_observation_count": len(benchmark),
        "correctness_rows_validated": len(correctness),
        "correctness_failures": 0,
        "invalid_timer_rows_in_input": summary.get("invalid_timer_rows"),
        "cohorts": sorted({r["cohort"] for r in rows}),
        "empirical_winner_counts": {
            s: sum(s in r["empirical_winner"].split(";") for r in rows) for s in STRATEGIES
        },
        "fixed_aqe_policy": aqe,
        "grouped_loco_fold_count": len(folds),
        "grouped_loco_selected_policy_by_fold": {r["held_out_cohort"]: r["selected_policy"] for r in folds},
        "grouped_loco_unique_selected_policies": sorted(selected_by_fold),
        "grouped_loco_prediction_count": total_predictions,
        "grouped_loco_exact_winner_accuracy_pct": 100.0 * cv_exact / total_predictions,
        "grouped_loco_within_10pct_pct": 100.0 * cv_within / total_predictions,
        "grouped_loco_mean_regret_pct": statistics.mean(cv_regrets),
        "grouped_loco_max_regret_pct": max(cv_regrets),
        "interpretation_limit": "Three expansion cohorts are the grouping units; only three held-out folds are available. Workload-template variants within a cohort are related. These are grouped workload-level results, not per-key selector accuracy, not Catalyst/JVM evidence, and not multi-node evidence.",
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "output_directory": str(out),
    }
    (out / "package13_summary.json").write_text(json.dumps(summary_out, indent=2) + "\n", encoding="utf-8")

    report = [
        "BD-03 PACKAGE 13 — GROUPED COHORT SELECTOR VALIDATION",
        "======================================================",
        f"Input Package 12 run: {input_root}",
        f"Workloads: {len(rows)}; strategy rows: {len(benchmark)}; correctness rows: {len(correctness)} PASS",
        "",
        "FIXED POLICY (ALL 18 WORKLOADS; RETROSPECTIVE)",
    ]
    for r in sorted(policy_rows, key=lambda x: x["mean_regret_pct"]):
        report.append(
            f"  {r['strategy']}: exact={r['exact_winner_accuracy_pct']:.1f}%; "
            f"within10={r['within_10pct_pct']:.1f}%; mean regret={r['mean_regret_pct']:.2f}%; "
            f"max regret={r['max_regret_pct']:.2f}%"
        )
    report += ["", "LEAVE-ONE-COHORT-OUT (TRAIN ON TWO COHORTS, TEST ON THE THIRD)"]
    for r in folds:
        report.append(
            f"  Hold out {r['held_out_cohort']}: choose {r['selected_policy']} from training; "
            f"test exact={r['test_exact_winner_accuracy_pct']}%; "
            f"within10={r['test_within_10pct_pct']}%; "
            f"mean regret={float(r['test_mean_regret_pct']):.3f}%"
        )
    report += [
        "",
        f"POOLED GROUPED-CV: exact={summary_out['grouped_loco_exact_winner_accuracy_pct']:.1f}%; "
        f"within10={summary_out['grouped_loco_within_10pct_pct']:.1f}%; "
        f"mean regret={summary_out['grouped_loco_mean_regret_pct']:.3f}%; "
        f"max regret={summary_out['grouped_loco_max_regret_pct']:.3f}%",
        "",
        "LIMITATIONS",
        "- Only three cohort-level held-out folds are available.",
        "- The 18 workload variants are related templates, not 18 independent datasets.",
        "- Results are workload-level strategy policy evidence, not per-key selector accuracy.",
        "- No BPAG-R timing, Catalyst/JVM integration, full JOB-scale, or multi-node validation is added here.",
        "- AQE is compared as an existing Spark baseline; it is not the project-specific learned selector.",
    ]
    (out / "package13_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")
    print("========== PACKAGE 13 COMPLETE ==========")
    print(f"Input: {input_root}")
    print(f"Output: {out}")
    print((out / "package13_report.txt").read_text(encoding="utf-8"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
