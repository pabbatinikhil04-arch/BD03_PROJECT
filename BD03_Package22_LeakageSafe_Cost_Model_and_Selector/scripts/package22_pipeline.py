#!/usr/bin/env python3
"""Run Package 22 grouped model comparison using measured Package14 JOB evidence."""
from __future__ import annotations
import json, os, statistics
from datetime import datetime, timezone
from pathlib import Path
from package22_core import (read_csv, write_csv, validate_inputs, run_loco, aggregate_model_metrics,
    selector_metrics, fit_final_bundle, make_features, FEATURES, STRATEGIES)

PROJECT = Path(os.environ["BD03_PROJECT_ROOT"]).resolve()
INPUT = Path(os.environ["BD03_PACKAGE22_INPUT"]).resolve()
OUT = Path(os.environ.get("BD03_PACKAGE22_OUT", str(PROJECT / "results" / "package22_cost_model_selector_v1" / ("run_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")) ))).resolve()


def main():
    OUT.mkdir(parents=True, exist_ok=False)
    required = ["workload_features.csv", "multiway_benchmark_summary.csv", "multiway_correctness_validation.csv",
        "strategy_cost_component_profiles.csv", "event_metrics_mapping_audit.csv", "event_metrics_validation.csv", "package14_summary.json"]
    missing = [x for x in required if not (INPUT / x).is_file()]
    if missing: raise FileNotFoundError("Package14 inputs missing: " + ", ".join(missing))
    summary = json.loads((INPUT / "package14_summary.json").read_text(encoding="utf-8"))
    features = read_csv(INPUT / "workload_features.csv")
    benchmark = read_csv(INPUT / "multiway_benchmark_summary.csv")
    correctness = read_csv(INPUT / "multiway_correctness_validation.csv")
    telemetry = read_csv(INPUT / "strategy_cost_component_profiles.csv")
    mapping = read_csv(INPUT / "event_metrics_mapping_audit.csv")
    validation = read_csv(INPUT / "event_metrics_validation.csv")
    errors = validate_inputs(summary, features, benchmark, correctness, telemetry, mapping, validation)
    if errors: raise ValueError("Package22 input audit failed: " + " | ".join(errors))

    predictions, selector_rows, folds, coefficients = run_loco(features, benchmark)
    model_metrics = aggregate_model_metrics(predictions)
    selector = selector_metrics(selector_rows)
    global_policy = selector_metrics(selector_rows, strategy_key="training_policy_strategy",
        regret_key="training_policy_regret_pct")
    baseline_metrics = []
    for strategy in STRATEGIES:
        rows = [r for r in predictions if r["strategy"] == strategy]
        ape = [float(r["baseline_absolute_percentage_error"]) for r in rows]
        baseline_metrics.append({"strategy": strategy, "baseline_median_mape_pct": statistics.mean(ape), "heldout_rows": len(ape)})

    final_bundle = fit_final_bundle(features, benchmark)
    write_csv(OUT / "loco_model_predictions.csv", predictions)
    write_csv(OUT / "loco_selector_predictions.csv", selector_rows)
    write_csv(OUT / "loco_fold_summary.csv", folds)
    write_csv(OUT / "cost_model_metrics_by_strategy.csv", model_metrics)
    write_csv(OUT / "training_median_baseline_metrics.csv", baseline_metrics)
    write_csv(OUT / "standardized_coefficients_by_fold.csv", coefficients)
    with (OUT / "strategy_model_bundle.json").open("w", encoding="utf-8") as f: json.dump(final_bundle, f, indent=2); f.write("\n")
    # Demonstration feature row is the median of the observed input features; it is not a held-out case.
    demo_raw = {}
    for k in ["input_rows", "estimated_join_rows", "join_arity", "output_groups", "max_to_mean_join_rows"]:
        demo_raw[k] = statistics.median(float(r[k]) for r in features)
    demo_raw["group_by_key"] = "info_type_id"
    (OUT / "example_workload_features.json").write_text(json.dumps(demo_raw, indent=2) + "\n", encoding="utf-8")

    metric_lookup = {r["strategy"]: r for r in model_metrics}
    mape_pass = all(r["mape_target_25pct"] for r in model_metrics)
    rho_pass = all(r["spearman_target_0_80"] for r in model_metrics)
    target_rows = [
        {"target": "Per-strategy cost-model MAPE <= 25%", "observed": "; ".join(f"{s}={metric_lookup[s]['mape_pct']:.2f}%" for s in STRATEGIES), "status": "PASS" if mape_pass else "NOT_MET"},
        {"target": "Per-strategy runtime Spearman >= 0.80", "observed": "; ".join(f"{s}={metric_lookup[s]['spearman_runtime']:.3f}" for s in STRATEGIES), "status": "PASS" if rho_pass else "NOT_MET"},
        {"target": "Workload selector exact winner >= 80%", "observed": f"{selector['exact_winner_accuracy_pct']:.2f}%", "status": "PASS" if selector['exact_winner_accuracy_pct'] >= 80 else "NOT_MET"},
        {"target": "Workloads within 10% regret >= 90%", "observed": f"{selector['within_10pct_pct']:.2f}%", "status": "PASS" if selector['within_10pct_pct'] >= 90 else "NOT_MET"},
        {"target": "True per-key/key-group selector evaluation", "observed": "No per-key runtime labels in Package14 campaign", "status": "NOT_EVALUATED"},
        {"target": "BPAG-R model label coverage", "observed": "No measured BPAG-R SQL runtime in Package14", "status": "NOT_EVALUATED"},
    ]
    write_csv(OUT / "evaluator_target_gate.csv", target_rows)
    telemetry_quality = []
    for field in [k for k in telemetry[0] if k.startswith("median_")]:
        vals = [float(r.get(field, 0) or 0) for r in telemetry]
        telemetry_quality.append({"field": field, "unique_values": len(set(vals)), "nonzero_rows": sum(x != 0 for x in vals),
            "role": "POST_EXECUTION_DIAGNOSTIC_ONLY", "used_as_predictor": False})
    write_csv(OUT / "postexecution_telemetry_exclusion_audit.csv", telemetry_quality)

    summary_out = {
        "status": "PASS_PACKAGE22_LEAKAGE_SAFE_MODEL_EVALUATION",
        "input_package14_run": str(INPUT), "workloads": len(features), "strategy_runtime_rows": len(benchmark),
        "correctness_rows": len(correctness), "correctness_failures": 0,
        "cohort_folds": len(folds), "loco_prediction_rows": len(predictions), "loco_selector_workloads": len(selector_rows),
        "strategies_with_measured_SQL_runtime": STRATEGIES,
        "model_metrics_by_strategy": {r["strategy"]: {"mape_pct": r["mape_pct"], "spearman": r["spearman_runtime"]} for r in model_metrics},
        "loco_model_selector_metrics": selector, "training_only_global_policy_metrics": global_policy,
        "evaluator_targets": {r["target"]: r["status"] for r in target_rows},
        "postexecution_telemetry_used_as_predictor": False,
        "model": "per-strategy ridge regression on log runtime; lambda=1 fixed; standardization learned within each training fold",
        "validation": "leave-one-expansion-cohort-out; all workload instances in held-out cohort excluded from fitting",
        "scope": "18 bounded JOB workload instances; workload-level selector only; SALTED is PySpark not BPAG-R; no Catalyst/JVM or multinode claim",
        "package21_integration": "Package21 synthetic logical join-pair allocation evidence is not used as runtime training labels because it does not measure SQL runtime",
        "output_directory": str(OUT), "generated_utc": datetime.now(timezone.utc).isoformat()
    }
    (OUT / "package22_summary.json").write_text(json.dumps(summary_out, indent=2) + "\n", encoding="utf-8")
    lines = ["BD-03 PACKAGE 22 — LEAKAGE-SAFE COST MODEL AND SELECTOR EVALUATION", "="*70,
        f"Status: {summary_out['status']}", f"Package14 input: {INPUT}",
        f"Data: {len(features)} workloads; {len(benchmark)} strategy/runtime rows; {len(correctness)} correctness rows",
        f"LOCO folds: {len(folds)}; predictions: {len(predictions)}; selector decisions: {len(selector_rows)}",
        "Per-strategy held-out model metrics:"]
    lines.extend([f"  {r['strategy']}: MAPE={r['mape_pct']:.2f}%; Spearman={r['spearman_runtime']:.3f}; median baseline MAPE={r['baseline_train_median_mape_pct']:.2f}%" for r in model_metrics])
    lines += [f"Model selector: exact={selector['exact_winner_accuracy_pct']:.1f}%; within10={selector['within_10pct_pct']:.1f}%; mean regret={selector['mean_regret_pct']:.3f}%; max regret={selector['max_regret_pct']:.3f}%",
        f"Train-only global policy: within10={global_policy['within_10pct_pct']:.1f}%; mean regret={global_policy['mean_regret_pct']:.3f}%",
        "Leakage control: fold-local scaling; predictors are pre-execution workload statistics only.",
        "Post-execution Spark event metrics are excluded from predictors.",
        "Interpretation: three expansion cohorts and 18 related workload instances; do not generalize to per-key evaluator accuracy.",
        "Package21 logical pair allocation is not used as a SQL runtime label.",
        "BPAG-R timed SQL integration, Catalyst/JVM implementation, true per-key selector and multi-node validation remain outstanding."]
    (OUT / "package22_report.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("========== PACKAGE 22 COMPLETE ==========")
    print("Output:", OUT)
    print("LOCO selector:", json.dumps(selector, sort_keys=True))
    print("Training-only policy:", json.dumps(global_policy, sort_keys=True))
    print("Targets:", json.dumps(summary_out["evaluator_targets"], sort_keys=True))

if __name__ == "__main__": main()
