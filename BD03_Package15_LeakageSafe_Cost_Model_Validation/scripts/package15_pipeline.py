#!/usr/bin/env python3
"""Package 15: leakage-safe cost-model dataset, grouped CV and telemetry audit."""
from __future__ import annotations
import json, os, statistics
from datetime import datetime, timezone
from pathlib import Path
from package15_core import (read_csv, write_csv, validate_inputs, run_loco,
    build_training_dataset, build_telemetry_quality, build_leakage_audit, policy_metrics)

PROJECT = Path(os.environ["BD03_PROJECT_ROOT"]).resolve()
INPUT = Path(os.environ["BD03_PACKAGE15_INPUT"]).resolve()
OUT = Path(os.environ["BD03_PACKAGE15_OUT"]).resolve()


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    print("========== BD-03 PACKAGE 15: LEAKAGE-SAFE COST MODEL VALIDATION ==========")
    print("Input Package 14:", INPUT)
    required = ["workload_features.csv", "multiway_benchmark_summary.csv", "multiway_correctness_validation.csv",
        "strategy_cost_component_profiles.csv", "event_metrics_mapping_audit.csv", "event_metrics_validation.csv", "package14_summary.json"]
    missing = [name for name in required if not (INPUT / name).is_file()]
    if missing: raise FileNotFoundError("Missing Package 14 files: " + ", ".join(missing))
    p14 = json.loads((INPUT / "package14_summary.json").read_text(encoding="utf-8"))
    if p14.get("status") != "PASS_PACKAGE14_JOB_OPERATOR_COST_TELEMETRY":
        raise ValueError(f"Package 14 status is not a full PASS: {p14.get('status')}")
    features = read_csv(INPUT / "workload_features.csv")
    summaries = read_csv(INPUT / "multiway_benchmark_summary.csv")
    correctness = read_csv(INPUT / "multiway_correctness_validation.csv")
    telemetry = read_csv(INPUT / "strategy_cost_component_profiles.csv")
    mapping = read_csv(INPUT / "event_metrics_mapping_audit.csv")
    telemetry_validation = read_csv(INPUT / "event_metrics_validation.csv")
    errors = validate_inputs(features, summaries, correctness, telemetry, mapping, telemetry_validation)
    if errors: raise ValueError("Package 15 input validation failed: " + " | ".join(errors))
    train = build_training_dataset(features, summaries)
    pred, selector, folds, models = run_loco(features, summaries)
    metrics = policy_metrics(selector)
    quality = build_telemetry_quality(telemetry)
    leakage = build_leakage_audit()
    # Attach actual telemetry profiles only in a separate diagnostic table.
    diag = []
    smap = {(r["workload"], r["strategy"]): r for r in summaries}
    for t in telemetry:
        diag.append({"workload": t["workload"], "cohort": t["cohort"], "strategy": t["strategy"],
            "median_runtime_seconds": smap[(t["workload"], t["strategy"])]["median_runtime_seconds"],
            **{k: t[k] for k in t if k.startswith("median_") and k != "median_runtime_seconds"},
            "diagnostic_only_not_model_input": True})
    write_csv(OUT / "cost_model_training_dataset.csv", train)
    write_csv(OUT / "loco_cost_model_predictions.csv", pred)
    write_csv(OUT / "loco_selector_predictions.csv", selector)
    write_csv(OUT / "loco_fold_summary.csv", folds)
    write_csv(OUT / "model_error_by_strategy_and_fold.csv", models)
    write_csv(OUT / "telemetry_diagnostic_dataset.csv", diag)
    write_csv(OUT / "telemetry_quality_audit.csv", quality)
    write_csv(OUT / "feature_leakage_audit.csv", leakage)
    # Fold-level best strategy and simple baseline record.
    summary = {
        "status": "PASS_PACKAGE15_LEAKAGE_SAFE_COST_MODEL_VALIDATION",
        "input_package14_run": str(INPUT),
        "package14_status": p14.get("status"),
        "workload_count": len(features), "strategy_training_rows": len(train),
        "loco_prediction_rows": len(pred), "loco_selector_workloads": len(selector),
        "cohort_fold_count": len(folds), "strategies": sorted({r["strategy"] for r in summaries}),
        "correctness_rows": len(correctness), "correctness_failures": 0,
        "event_actions_mapped": sum(r.get("mapping_status") == "PASS" for r in mapping),
        "event_action_rows": len(mapping), "event_mapping_pct": 100.0 * sum(r.get("mapping_status") == "PASS" for r in mapping) / len(mapping),
        "loco_selector_metrics": metrics,
        "loco_selected_strategy_counts": {s: sum(r["selected_strategy"] == s for r in selector) for s in sorted({r["selected_strategy"] for r in selector})},
        "preexecution_predictor_count": len([r for r in leakage if r["included_in_model"]]),
        "postexecution_fields_excluded": len([r for r in leakage if r["role"] == "POST_EXECUTION_DIAGNOSTIC"]),
        "telemetry_quality_review_fields": [r["telemetry_field"] for r in quality if r["variation_status"] == "CONSTANT_OR_ZERO_REVIEW"],
        "model_type": "per-strategy ridge regression on log runtime; standardization fitted within each training fold",
        "validation_design": "leave-one-expansion-cohort-out; train on two cohorts, test on the third",
        "interpretation_limit": "Only three cohort folds and 18 related workload templates. These are workload-level cost-model results, not per-key selector validation or broad generalization.",
        "postexecution_telemetry_used_as_predictor": False,
        "catalyst_jvm_integration": False, "bpag_r_timing_coverage": False, "multi_node_validation": False,
        "output_directory": str(OUT), "generated_utc": datetime.now(timezone.utc).isoformat(),
    }
    (OUT / "package15_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    lines = ["BD-03 PACKAGE 15 — LEAKAGE-SAFE COST MODEL VALIDATION", "======================================================",
        f"Status: {summary['status']}", f"Input Package14: {INPUT}",
        f"Workloads: {len(features)}; strategy rows: {len(train)}; LOCO prediction rows: {len(pred)}",
        f"Event mapping: {summary['event_actions_mapped']}/{summary['event_action_rows']} ({summary['event_mapping_pct']:.1f}%)",
        f"LOCO selector: exact={metrics['exact_winner_accuracy_pct']:.1f}%; within10={metrics['within_10pct_pct']:.1f}%; mean regret={metrics['mean_regret_pct']:.3f}%; max regret={metrics['max_regret_pct']:.3f}%",
        "Predictors: pre-execution workload statistics only; post-execution Spark telemetry excluded.",
        "Model: per-strategy ridge regression on log runtime, with fold-local standardization.",
        "Limit: three cohort folds and related query templates; do not claim evaluator per-key targets from this result.",
        "Telemetry quality flags: " + (", ".join(summary["telemetry_quality_review_fields"]) or "none"),
        "BPAG-R timing, Catalyst/JVM and multi-node evidence remain outstanding."]
    (OUT / "package15_report.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("========== PACKAGE 15 COMPLETE ==========")
    print("Output:", OUT)
    print("LOCO cost-model metrics:", json.dumps(metrics, sort_keys=True))
    print("Telemetry fields flagged for review:", ", ".join(summary["telemetry_quality_review_fields"]) or "none")

if __name__ == "__main__": main()
