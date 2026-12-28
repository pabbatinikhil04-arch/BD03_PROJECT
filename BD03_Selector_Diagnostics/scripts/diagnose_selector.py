#!/usr/bin/env python3
"""Inspect BD-03 per-key LODO selector errors without rerunning Spark or fitting models."""
import csv
import math
from collections import Counter, defaultdict
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "results/per_key_cost_model_v1"
OUT = SRC / "diagnostics_v1"

FILES = {
    "decisions": SRC / "selector_lodo_decisions.csv",
    "predictions": SRC / "cost_model_lodo_predictions.csv",
    "ablations": SRC / "preexecution_feature_ablation_lodo.csv",
    "metrics": SRC / "cost_model_selector_metrics.csv",
    "training": SRC / "per_key_group_cost_training_data.csv",
}

def read_csv(path):
    if not path.is_file():
        raise FileNotFoundError(f"Required model output missing: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            raise ValueError(f"CSV has no header: {path}")
        return list(reader)

def write_csv(path, rows, columns):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)

def f(row, name, default=float("nan")):
    try:
        return float(row.get(name, ""))
    except (TypeError, ValueError):
        return default

def pct(x):
    return round(x, 4) if math.isfinite(x) else "NA"

def main():
    decisions = read_csv(FILES["decisions"])
    predictions = read_csv(FILES["predictions"])
    ablations = read_csv(FILES["ablations"])
    metrics = read_csv(FILES["metrics"])
    training = read_csv(FILES["training"])

    required_d = {"dataset", "key", "predicted_strategy", "exhaustive_best_strategy",
                  "choice_correct", "chosen_actual_seconds", "exhaustive_best_seconds", "regret_percent"}
    required_p = {"dataset", "key", "strategy", "actual_median_seconds",
                  "predicted_median_seconds", "absolute_percentage_error", "held_out_dataset"}
    if decisions and not required_d.issubset(decisions[0]):
        raise ValueError(f"Unexpected decision schema: {list(decisions[0])}")
    if predictions and not required_p.issubset(predictions[0]):
        raise ValueError(f"Unexpected prediction schema: {list(predictions[0])}")

    # Index each key's LODO strategy predictions for prediction-margin analysis.
    pred_index = defaultdict(list)
    for r in predictions:
        pred_index[(r["dataset"], str(r["key"]))].append(r)

    error_rows = []
    for d in decisions:
        key = (d["dataset"], str(d["key"]))
        ps = sorted(pred_index.get(key, []), key=lambda x: f(x, "predicted_median_seconds"))
        best_pred = ps[0] if ps else {}
        second_pred = ps[1] if len(ps) > 1 else {}
        pred_margin = f(second_pred, "predicted_median_seconds") - f(best_pred, "predicted_median_seconds")
        actual_margin = f(d, "chosen_actual_seconds") - f(d, "exhaustive_best_seconds")
        correct = str(d["choice_correct"]).lower() in ("true", "1", "yes")
        if not correct:
            error_rows.append({
                "held_out_dataset": d.get("held_out_dataset", ""),
                "dataset": d["dataset"], "key": d["key"],
                "predicted_strategy": d["predicted_strategy"],
                "exhaustive_best_strategy": d["exhaustive_best_strategy"],
                "chosen_actual_seconds": d["chosen_actual_seconds"],
                "best_actual_seconds": d["exhaustive_best_seconds"],
                "actual_regret_percent": d["regret_percent"],
                "predicted_best_cost_seconds": best_pred.get("predicted_median_seconds", ""),
                "predicted_second_cost_seconds": second_pred.get("predicted_median_seconds", ""),
                "predicted_cost_margin_seconds": pred_margin if math.isfinite(pred_margin) else "",
                "actual_cost_gap_seconds": actual_margin,
            })

    write_csv(OUT / "selector_incorrect_decisions.csv", error_rows, [
        "held_out_dataset", "dataset", "key", "predicted_strategy", "exhaustive_best_strategy",
        "chosen_actual_seconds", "best_actual_seconds", "actual_regret_percent",
        "predicted_best_cost_seconds", "predicted_second_cost_seconds",
        "predicted_cost_margin_seconds", "actual_cost_gap_seconds",
    ])

    by_fold = defaultdict(list)
    for d in decisions:
        by_fold[d.get("held_out_dataset", d["dataset"])].append(d)
    fold_rows = []
    for fold, rows in sorted(by_fold.items()):
        n = len(rows)
        correct = sum(str(r["choice_correct"]).lower() in ("true", "1", "yes") for r in rows)
        regrets = [f(r, "regret_percent") for r in rows]
        fold_rows.append({
            "held_out_dataset": fold,
            "key_groups": n,
            "correct_choices": correct,
            "accuracy_percent": 100.0 * correct / n if n else 0,
            "mean_regret_percent": sum(regrets) / n if n else 0,
            "groups_within_10pct_regret_percent": 100.0 * sum(x <= 10 for x in regrets) / n if n else 0,
        })
    write_csv(OUT / "selector_fold_summary.csv", fold_rows, [
        "held_out_dataset", "key_groups", "correct_choices", "accuracy_percent",
        "mean_regret_percent", "groups_within_10pct_regret_percent",
    ])

    strategy_counts = Counter(r["exhaustive_best_strategy"] for r in decisions)
    pred_counts = Counter(r["predicted_strategy"] for r in decisions)
    ablation_cols = list(ablations[0]) if ablations else []
    metrics_cols = list(metrics[0]) if metrics else []
    training_datasets = sorted({r.get("dataset", "") for r in training})
    keys = sorted({(r.get("dataset", ""), r.get("key", "")) for r in decisions})

    report = [
        "BD-03 SELECTOR ERROR DIAGNOSTICS",
        f"Generated UTC: {datetime.now(timezone.utc).isoformat()}",
        f"Project root: {ROOT}",
        f"Datasets: {', '.join(training_datasets)}",
        f"Decision rows: {len(decisions)}",
        f"Prediction rows: {len(predictions)}",
        f"Unique key groups: {len(keys)}",
        f"Correct choices: {len(decisions) - len(error_rows)}",
        f"Incorrect choices: {len(error_rows)}",
        f"Accuracy (%): {100*(len(decisions)-len(error_rows))/len(decisions) if decisions else 0:.2f}",
        "",
        "EXHAUSTIVE-BEST STRATEGY COUNTS",
    ]
    for s, n in sorted(strategy_counts.items()): report.append(f"{s}: {n}")
    report += ["", "PREDICTED STRATEGY COUNTS"]
    for s, n in sorted(pred_counts.items()): report.append(f"{s}: {n}")
    report += ["", "PER-HELD-OUT-DATASET SUMMARY"]
    for r in fold_rows:
        report.append(
            f"{r['held_out_dataset']}: {r['correct_choices']}/{r['key_groups']} correct; "
            f"accuracy={r['accuracy_percent']:.2f}%; mean regret={r['mean_regret_percent']:.3f}%"
        )
    report += ["", "FEATURE ABLATION TABLE"]
    if ablations:
        report.append("Columns: " + ", ".join(ablation_cols))
        for r in ablations:
            report.append(str(r))
    report += ["", "METRIC TABLE"]
    if metrics:
        report.append("Columns: " + ", ".join(metrics_cols))
        for r in metrics:
            report.append(str(r))
    report += [
        "", "INTERPRETATION NOTES",
        "1. This is a diagnostic of the existing held-out predictions; no model was refitted.",
        "2. Low selector accuracy with low regret means the chosen strategy is often near-optimal but not the exact fastest measured choice.",
        "3. Compare the incorrect choices and fold summaries before changing model features or regularization.",
        "4. Do not select features or hyperparameters using the held-out dataset outcomes and then report the same folds as unbiased evaluation.",
        "5. The evidence covers isolated Oracle heavy-key microbenchmarks from the datasets listed above, not full multiway joins.",
    ]
    (OUT / "selector_diagnostics_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")

    print("\n========== SELECTOR DIAGNOSTICS COMPLETE ==========")
    print("Decisions:", len(decisions))
    print("Incorrect decisions:", len(error_rows))
    print("Per-fold summaries:", len(fold_rows))
    print("Exhaustive winner counts:", dict(strategy_counts))
    print("Predicted strategy counts:", dict(pred_counts))
    print("Outputs:", OUT)
    print("PASS: diagnostic artifacts generated; no model retraining performed.")

if __name__ == "__main__":
    main()
