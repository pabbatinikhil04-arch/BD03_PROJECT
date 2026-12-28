#!/usr/bin/env python3
"""Build a leakage-safe per-key-group cost model and selector for BD-03.

The target is median measured wall-clock time for one isolated Oracle heavy-key
join+aggregation microbenchmark. Event-log metrics are merged for calibration
and diagnostics only; they are NOT used as pre-execution predictors.
"""

import csv
import json
import math
import statistics
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

ROOT = Path.cwd()
BENCH = ROOT / "results/per_key_group_benchmark_v1"
EVENT = BENCH / "event_extraction_v1"
OUT = ROOT / "results/per_key_cost_model_v1"

SUMMARY_FILE = BENCH / "per_key_group_strategy_summary.csv"
VALIDATION_FILE = BENCH / "per_key_group_validation.csv"
WINNER_FILE = BENCH / "per_key_group_exhaustive_best.csv"
EVENT_FILE = EVENT / "per_key_group_event_metrics.csv"
MANIFEST_FILE = EVENT / "event_metrics_manifest.json"
ORACLE_FILE = ROOT / "results/cost_model_v1/oracle_heavy_key_groups_gt1pct.csv"
SKEW_FILE = ROOT / "results/skew_statistics.csv"

STRATEGIES = [
    "NO_CHANGE_SHUFFLE",
    "BROADCAST_JOIN",
    "SALTED_AGG_8",
    "EXACT_FREQ_SPLIT_AGG",
]
MEASURED_RUNS_REQUIRED = 5
RIDGE_ALPHA = 2.0

# Only information available before a strategy is executed is used below.
BASE_FEATURES = [
    "log_key_frequency",
    "frequency_share",
    "log_input_rows",
    "log_distinct_keys",
    "log_max_frequency",
    "log_mean_frequency",
    "hhi",
    "top1_share",
    "top10_share",
    "key_frequency_over_mean",
    "key_to_target_partition_ratio",
    "log_key_frequency_x_broadcast",
    "log_key_frequency_x_salting",
    "log_key_frequency_x_split",
    "frequency_share_x_broadcast",
    "frequency_share_x_salting",
    "frequency_share_x_split",
    "strategy_broadcast",
    "strategy_salting",
    "strategy_split",
]

ABLATIONS = {
    "FULL_PREEXECUTION": BASE_FEATURES,
    "FREQUENCY_ONLY": [
        "log_key_frequency", "frequency_share", "key_frequency_over_mean",
        "key_to_target_partition_ratio", "strategy_broadcast",
        "strategy_salting", "strategy_split",
    ],
    "SKEW_ONLY": [
        "log_max_frequency", "log_mean_frequency", "hhi", "top1_share",
        "top10_share", "strategy_broadcast", "strategy_salting",
        "strategy_split",
    ],
    "STRATEGY_ONLY": [
        "strategy_broadcast", "strategy_salting", "strategy_split",
    ],
    "NO_KEY_FREQUENCY": [
        "log_input_rows", "log_distinct_keys", "log_max_frequency",
        "log_mean_frequency", "hhi", "top1_share", "top10_share",
        "strategy_broadcast", "strategy_salting", "strategy_split",
    ],
}

EVENT_NUMERIC_FIELDS = [
    "successful_task_count", "median_task_duration_ms",
    "q1_task_duration_ms", "q3_task_duration_ms", "max_task_duration_ms",
    "max_stage_max_median_ratio", "executor_run_time_ms",
    "executor_cpu_time_ns", "jvm_gc_time_ms", "shuffle_read_bytes",
    "shuffle_write_bytes", "shuffle_records_read",
    "shuffle_records_written", "memory_bytes_spilled",
    "disk_bytes_spilled", "max_peak_execution_memory_bytes",
    "input_bytes", "output_bytes",
]


def read_csv(path):
    if not path.exists():
        raise FileNotFoundError(f"Required file missing: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            raise ValueError(f"Missing CSV header: {path}")
        return list(reader)


def write_csv(path, rows, columns=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if columns is None:
        columns = list(rows[0].keys()) if rows else []
    if not columns:
        raise ValueError(f"No columns defined for output {path}")
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def numeric(value, label, default=None):
    if value is None or value == "":
        if default is not None:
            return float(default)
        raise ValueError(f"Missing numeric value for {label}")
    x = float(value)
    if not math.isfinite(x):
        raise ValueError(f"Non-finite number for {label}: {value}")
    return x


def median(values):
    values = [float(x) for x in values]
    if not values:
        return 0.0
    return float(statistics.median(values))


def rank_values(values):
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i + 1
        while j < len(order) and values[order[j]] == values[order[i]]:
            j += 1
        average_rank = ((i + 1) + j) / 2.0
        for p in range(i, j):
            ranks[order[p]] = average_rank
        i = j
    return ranks


def spearman(actual, predicted):
    if len(actual) < 2:
        return float("nan")
    ra = np.asarray(rank_values(list(actual)), dtype=float)
    rp = np.asarray(rank_values(list(predicted)), dtype=float)
    if np.std(ra) == 0 or np.std(rp) == 0:
        return float("nan")
    return float(np.corrcoef(ra, rp)[0, 1])


def fit_ridge(x_rows, y_seconds, alpha=RIDGE_ALPHA):
    """Ridge regression on log(seconds), with train-fold scaling only."""
    x = np.asarray(x_rows, dtype=float)
    y = np.log(np.asarray(y_seconds, dtype=float))
    if x.ndim != 2 or len(x) != len(y) or len(y) < 3:
        raise ValueError("Insufficient or invalid training data for ridge model")
    mu = x.mean(axis=0)
    sd = x.std(axis=0)
    sd[sd == 0] = 1.0
    z = (x - mu) / sd
    design = np.column_stack([np.ones(len(z)), z])
    penalty = np.eye(design.shape[1]) * alpha
    penalty[0, 0] = 0.0
    beta = np.linalg.solve(design.T @ design + penalty, design.T @ y)
    return {"mu": mu, "sd": sd, "beta": beta}


def predict_seconds(model, x_rows):
    x = np.asarray(x_rows, dtype=float)
    z = (x - model["mu"]) / model["sd"]
    design = np.column_stack([np.ones(len(z)), z])
    return np.exp(design @ model["beta"])


def strategy_flags(strategy):
    return {
        "strategy_broadcast": 1.0 if strategy == "BROADCAST_JOIN" else 0.0,
        "strategy_salting": 1.0 if strategy == "SALTED_AGG_8" else 0.0,
        "strategy_split": 1.0 if strategy == "EXACT_FREQ_SPLIT_AGG" else 0.0,
    }


def make_features(key_row, skew_row, strategy):
    n = numeric(key_row["input_rows"], "input_rows")
    freq = numeric(key_row["exact_frequency"], "exact_frequency")
    distinct = numeric(skew_row["distinct_keys"], "distinct_keys")
    max_freq = numeric(skew_row["max_frequency"], "max_frequency")
    mean_freq = numeric(skew_row["mean_frequency"], "mean_frequency")
    median_freq = numeric(skew_row.get("median_frequency", 0), "median_frequency", 0)
    top1 = numeric(skew_row.get("top1_share", 0), "top1_share", 0)
    top10 = numeric(skew_row.get("top10_share", 0), "top10_share", 0)
    hhi = numeric(skew_row.get("hhi", 0), "hhi", 0)
    share = freq / n
    key_over_mean = freq / mean_freq if mean_freq > 0 else 0.0
    target_rows = n / 10.0
    key_to_target = freq / target_rows if target_rows > 0 else 0.0
    flags = strategy_flags(strategy)
    log_freq = math.log1p(freq)
    features = {
        "log_key_frequency": log_freq,
        "frequency_share": share,
        "log_input_rows": math.log1p(n),
        "log_distinct_keys": math.log1p(distinct),
        "log_max_frequency": math.log1p(max_freq),
        "log_mean_frequency": math.log1p(mean_freq),
        "hhi": hhi,
        "top1_share": top1,
        "top10_share": top10,
        "key_frequency_over_mean": key_over_mean,
        "key_to_target_partition_ratio": key_to_target,
        "log_key_frequency_x_broadcast": log_freq * flags["strategy_broadcast"],
        "log_key_frequency_x_salting": log_freq * flags["strategy_salting"],
        "log_key_frequency_x_split": log_freq * flags["strategy_split"],
        "frequency_share_x_broadcast": share * flags["strategy_broadcast"],
        "frequency_share_x_salting": share * flags["strategy_salting"],
        "frequency_share_x_split": share * flags["strategy_split"],
        **flags,
    }
    return features


def load_and_validate_inputs():
    # Verify the previous event extraction stage's manifest.
    if not MANIFEST_FILE.exists():
        raise FileNotFoundError(MANIFEST_FILE)
    manifest = json.loads(MANIFEST_FILE.read_text(encoding="utf-8"))
    if manifest.get("final_status") != "PASS":
        raise RuntimeError("Event extraction manifest is not PASS")

    summaries = read_csv(SUMMARY_FILE)
    validations = read_csv(VALIDATION_FILE)
    exhaustive = read_csv(WINNER_FILE)
    events = read_csv(EVENT_FILE)
    oracle_rows = read_csv(ORACLE_FILE)
    skew_rows = read_csv(SKEW_FILE)

    if len(summaries) != 104:
        raise ValueError(f"Expected 104 strategy summaries, found {len(summaries)}")
    if len(validations) != 104:
        raise ValueError(f"Expected 104 validation rows, found {len(validations)}")
    if len(exhaustive) != 26:
        raise ValueError(f"Expected 26 exhaustive winners, found {len(exhaustive)}")
    if len(events) != 624:
        raise ValueError(f"Expected 624 event rows, found {len(events)}")
    if len(oracle_rows) != 26:
        raise ValueError(f"Expected 26 Oracle groups, found {len(oracle_rows)}")

    failed_validations = [r for r in validations if r.get("validation_status") != "PASS" or int(r.get("correctness_mismatches", 0)) != 0]
    if failed_validations:
        raise RuntimeError(f"Found {len(failed_validations)} failed strategy validations")

    skew = {r["dataset"]: r for r in skew_rows}
    oracle = {}
    for r in oracle_rows:
        k = (r["dataset"], str(r["key"]))
        if k in oracle:
            raise ValueError(f"Duplicate Oracle key: {k}")
        oracle[k] = r

    # Aggregate measured event metrics only; warm-ups are excluded.
    event_groups = defaultdict(list)
    for r in events:
        if r.get("run_type") != "MEASURED":
            continue
        k = (r["dataset"], str(r["key"]), r["strategy"])
        event_groups[k].append(r)

    summary_map = {}
    for r in summaries:
        k = (r["dataset"], str(r["key"]), r["strategy"])
        if k in summary_map:
            raise ValueError(f"Duplicate strategy summary: {k}")
        if r["strategy"] not in STRATEGIES:
            raise ValueError(f"Unexpected strategy: {r['strategy']}")
        if int(r["measured_runs"]) != MEASURED_RUNS_REQUIRED:
            raise ValueError(f"Expected 5 measured runs for {k}")
        if str(r.get("all_runs_correct", "")).lower() != "true":
            raise ValueError(f"Summary indicates failed runs for {k}")
        summary_map[k] = r

    if set(summary_map) != set(event_groups):
        missing_events = set(summary_map) - set(event_groups)
        extra_events = set(event_groups) - set(summary_map)
        raise ValueError(f"Summary/event key mismatch; missing={len(missing_events)}, extra={len(extra_events)}")

    for k, rows in event_groups.items():
        if len(rows) != MEASURED_RUNS_REQUIRED:
            raise ValueError(f"Expected 5 measured event rows for {k}, found {len(rows)}")
        if any(r.get("metric_status") != "PASS" for r in rows):
            raise ValueError(f"Event metrics not PASS for {k}")

    # Confirm complete 4-strategy coverage for each Oracle key.
    group_strategies = defaultdict(set)
    for dataset, key, strategy in summary_map:
        group_strategies[(dataset, key)].add(strategy)
    if len(group_strategies) != 26:
        raise ValueError(f"Expected 26 key groups, found {len(group_strategies)}")
    incomplete = [k for k, ss in group_strategies.items() if ss != set(STRATEGIES)]
    if incomplete:
        raise ValueError(f"Incomplete strategy coverage: {incomplete[:5]}")

    return manifest, summary_map, event_groups, oracle, skew, exhaustive


def build_training_rows(summary_map, event_groups, oracle, skew):
    rows = []
    for (dataset, key, strategy), summary in sorted(summary_map.items()):
        key_info = oracle.get((dataset, key))
        if key_info is None:
            raise ValueError(f"No Oracle metadata for {dataset} key={key}")
        skew_info = skew.get(dataset)
        if skew_info is None:
            raise ValueError(f"No skew statistics for {dataset}")

        seconds = numeric(summary["median_seconds"], "median_seconds")
        if seconds <= 0:
            raise ValueError(f"Nonpositive median runtime for {dataset}/{key}/{strategy}")

        feature_dict = make_features(key_info, skew_info, strategy)
        event_rows = event_groups[(dataset, key, strategy)]

        result = {
            "dataset": dataset,
            "key": key,
            "strategy": strategy,
            "exact_frequency": int(numeric(key_info["exact_frequency"], "exact_frequency")),
            "input_rows": int(numeric(key_info["input_rows"], "input_rows")),
            "frequency_share": numeric(key_info["frequency_share"], "frequency_share"),
            "measured_runs": int(summary["measured_runs"]),
            "median_elapsed_seconds": seconds,
            "q1_elapsed_seconds": numeric(summary["q1_seconds"], "q1_seconds"),
            "q3_elapsed_seconds": numeric(summary["q3_seconds"], "q3_seconds"),
            **feature_dict,
        }

        # These are observed outcomes for cost diagnostics/calibration only.
        for field in EVENT_NUMERIC_FIELDS:
            vals = [numeric(er.get(field, 0), field, 0) for er in event_rows]
            result["observed_median_" + field] = median(vals)
        result["observed_median_total_shuffle_bytes"] = (
            result["observed_median_shuffle_read_bytes"]
            + result["observed_median_shuffle_write_bytes"]
        )
        result["event_run_count"] = len(event_rows)
        rows.append(result)

    return rows


def lodo_evaluate(rows, feature_names):
    datasets = sorted({r["dataset"] for r in rows})
    if len(datasets) < 3:
        raise ValueError("Need at least three separate datasets for leave-one-dataset-out evaluation")

    predictions = []
    decisions = []
    for heldout in datasets:
        train = [r for r in rows if r["dataset"] != heldout]
        test = [r for r in rows if r["dataset"] == heldout]
        x_train = [[r[f] for f in feature_names] for r in train]
        y_train = [r["median_elapsed_seconds"] for r in train]
        model = fit_ridge(x_train, y_train)
        x_test = [[r[f] for f in feature_names] for r in test]
        predicted = predict_seconds(model, x_test)

        by_key = defaultdict(list)
        for row, p in zip(test, predicted):
            p = float(p)
            actual = row["median_elapsed_seconds"]
            predictions.append({
                "held_out_dataset": heldout,
                "dataset": row["dataset"],
                "key": row["key"],
                "strategy": row["strategy"],
                "actual_median_seconds": actual,
                "predicted_median_seconds": p,
                "absolute_percentage_error": abs(p - actual) / actual * 100.0,
            })
            by_key[(row["dataset"], row["key"])].append((row, p))

        for (dataset, key), candidates in sorted(by_key.items()):
            chosen_row, _ = min(candidates, key=lambda item: item[1])
            actual_best_row, _ = min(
                candidates, key=lambda item: item[0]["median_elapsed_seconds"]
            )
            chosen_actual = chosen_row["median_elapsed_seconds"]
            best_actual = actual_best_row["median_elapsed_seconds"]
            decisions.append({
                "held_out_dataset": heldout,
                "dataset": dataset,
                "key": key,
                "predicted_strategy": chosen_row["strategy"],
                "exhaustive_best_strategy": actual_best_row["strategy"],
                "choice_correct": chosen_row["strategy"] == actual_best_row["strategy"],
                "chosen_actual_seconds": chosen_actual,
                "exhaustive_best_seconds": best_actual,
                "regret_percent": max(0.0, (chosen_actual / best_actual - 1.0) * 100.0),
            })

    return predictions, decisions


def metrics_for_predictions(predictions, decisions, model_name):
    actual = [r["actual_median_seconds"] for r in predictions]
    pred = [r["predicted_median_seconds"] for r in predictions]
    mape = float(np.mean([abs(p - a) / a for a, p in zip(actual, pred)]) * 100.0)
    rho = spearman(actual, pred)
    accuracy = 100.0 * sum(r["choice_correct"] for r in decisions) / len(decisions)
    mean_regret = float(np.mean([r["regret_percent"] for r in decisions]))
    within10 = 100.0 * sum(r["regret_percent"] <= 10.0 for r in decisions) / len(decisions)
    return {
        "model": model_name,
        "lodo_mape_percent": mape,
        "lodo_spearman": rho,
        "selector_accuracy_percent": accuracy,
        "mean_regret_percent": mean_regret,
        "key_groups_within_10pct_regret_percent": within10,
        "prediction_rows": len(predictions),
        "key_group_decisions": len(decisions),
        "folds": len({r["held_out_dataset"] for r in predictions}),
    }


def build_component_profile(rows):
    grouped = defaultdict(list)
    for r in rows:
        grouped[r["strategy"]].append(r)
    output = []
    fields = [
        "median_elapsed_seconds", "observed_median_total_shuffle_bytes",
        "observed_median_executor_cpu_time_ns",
        "observed_median_executor_run_time_ms",
        "observed_median_max_stage_max_median_ratio",
        "observed_median_memory_bytes_spilled",
        "observed_median_disk_bytes_spilled",
        "observed_median_max_peak_execution_memory_bytes",
    ]
    for strategy, items in sorted(grouped.items()):
        row = {"strategy": strategy, "key_group_strategy_rows": len(items)}
        for field in fields:
            row["median_" + field] = median([x[field] for x in items])
        output.append(row)
    return output


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    manifest, summary_map, event_groups, oracle, skew, exhaustive = load_and_validate_inputs()
    rows = build_training_rows(summary_map, event_groups, oracle, skew)

    # Save the merged dataset. Observed fields are explicitly labeled.
    write_csv(OUT / "per_key_group_cost_training_data.csv", rows)

    predictions, decisions = lodo_evaluate(rows, BASE_FEATURES)
    write_csv(OUT / "cost_model_lodo_predictions.csv", predictions)
    write_csv(OUT / "selector_lodo_decisions.csv", decisions)

    main_metrics = metrics_for_predictions(predictions, decisions, "FULL_PREEXECUTION_RIDGE")
    metric_rows = [
        {"metric": "LODO MAPE (%)", "value": main_metrics["lodo_mape_percent"], "target": "<=25", "status": "PASS" if main_metrics["lodo_mape_percent"] <= 25 else "NOT_MET"},
        {"metric": "LODO Spearman", "value": main_metrics["lodo_spearman"], "target": ">=0.80", "status": "PASS" if math.isfinite(main_metrics["lodo_spearman"]) and main_metrics["lodo_spearman"] >= 0.80 else "NOT_MET"},
        {"metric": "Per-key-group selector accuracy (%)", "value": main_metrics["selector_accuracy_percent"], "target": ">=80", "status": "PASS" if main_metrics["selector_accuracy_percent"] >= 80 else "NOT_MET"},
        {"metric": "Mean regret (%)", "value": main_metrics["mean_regret_percent"], "target": "minimize; evaluator target <=10% for >=90% of groups", "status": "REVIEW"},
        {"metric": "Key groups within 10% regret (%)", "value": main_metrics["key_groups_within_10pct_regret_percent"], "target": ">=90", "status": "PASS" if main_metrics["key_groups_within_10pct_regret_percent"] >= 90 else "NOT_MET"},
    ]
    write_csv(OUT / "cost_model_selector_metrics.csv", metric_rows)

    # Honest feature-set ablation comparison; these are pre-execution feature ablations.
    # They do NOT claim to be the evaluator's shuffle/replication/CPU/imbalance-term ablation.
    ablation_rows = []
    for name, features in ABLATIONS.items():
        p, d = lodo_evaluate(rows, features)
        m = metrics_for_predictions(p, d, name)
        ablation_rows.append(m)
    write_csv(OUT / "preexecution_feature_ablation_lodo.csv", ablation_rows)

    write_csv(OUT / "observed_cost_component_profile.csv", build_component_profile(rows))

    # Fit a full-data model for prospective inference only. Its predictions are not unbiased evaluation.
    x_all = [[r[f] for f in BASE_FEATURES] for r in rows]
    y_all = [r["median_elapsed_seconds"] for r in rows]
    full_model = fit_ridge(x_all, y_all)
    all_datasets = sorted({r["dataset"] for r in rows})
    keys = sorted({(r["dataset"], r["key"]) for r in rows})
    training_index = {(r["dataset"], r["key"], r["strategy"]): r for r in rows}
    full_predictions = []
    for dataset, key in keys:
        candidates = []
        for strategy in STRATEGIES:
            r = training_index[(dataset, key, strategy)]
            x = [[r[f] for f in BASE_FEATURES]]
            p = float(predict_seconds(full_model, x)[0])
            candidates.append((strategy, p, r["median_elapsed_seconds"]))
            full_predictions.append({
                "dataset": dataset,
                "key": key,
                "strategy": strategy,
                "predicted_seconds_full_fit": p,
                "observed_seconds_for_reference_only": r["median_elapsed_seconds"],
                "prediction_scope": "full-data fit; not held-out evaluation",
            })
    write_csv(OUT / "full_fit_selector_predictions.csv", full_predictions)

    coef = [{"term": "intercept_log_seconds", "coefficient": float(full_model["beta"][0])}]
    for name, value in zip(BASE_FEATURES, full_model["beta"][1:]):
        coef.append({"term": name, "coefficient": float(value)})
    write_csv(OUT / "cost_model_coefficients.csv", coef)

    # Confirm computed exhaustive best choices agree with the benchmark's winner file.
    recorded = {(r["dataset"], str(r["key"])): r["exhaustive_best_strategy"] for r in exhaustive}
    computed = {}
    for k in keys:
        candidates = [training_index[(k[0], k[1], s)] for s in STRATEGIES]
        computed[k] = min(candidates, key=lambda r: r["median_elapsed_seconds"])["strategy"]
    winner_mismatch = sum(recorded.get(k) != v for k, v in computed.items())
    if winner_mismatch:
        raise RuntimeError(f"Exhaustive winner mismatch count: {winner_mismatch}")

    report_lines = [
        "BD-03 PER-KEY-GROUP COST MODEL AND SELECTOR REPORT",
        f"Generated UTC: {datetime.now(timezone.utc).isoformat()}",
        f"Event extraction status: {manifest.get('final_status')}",
        f"Datasets represented: {len(all_datasets)} ({', '.join(all_datasets)})",
        f"Oracle key groups: {len(keys)}",
        f"Strategy observations: {len(rows)}",
        f"Event measured runs per key-strategy: {MEASURED_RUNS_REQUIRED}",
        "Evaluation: leave-one-dataset-out (entire dataset held out per fold)",
        "Target: median measured seconds for an isolated heavy-key join+aggregation microbenchmark",
        "Predictors: pre-execution key frequency/share and dataset skew statistics plus strategy indicators/interactions",
        "Observed event metrics: used for diagnostics/profile only, not predictor inputs (leakage prevention)",
        "",
        f"LODO MAPE (%): {main_metrics['lodo_mape_percent']:.4f}",
        f"LODO Spearman: {main_metrics['lodo_spearman']:.4f}",
        f"Per-key-group selector accuracy (%): {main_metrics['selector_accuracy_percent']:.2f}",
        f"Mean regret (%): {main_metrics['mean_regret_percent']:.2f}",
        f"Groups within 10% regret (%): {main_metrics['key_groups_within_10pct_regret_percent']:.2f}",
        f"Exhaustive winner agreement with benchmark CSV: {26-winner_mismatch}/26",
        "",
        "INTERPRETATION AND LIMITATIONS",
        "1. The 26 Oracle groups come from Zipf 1.0, 1.5 and 2.0 only; TPC-DS SF1 and Zipf 0.5 have no >1% Oracle groups.",
        "2. These results describe isolated-key microbenchmarks, not full-query performance or multiway-join generalization.",
        "3. Three held-out dataset folds are a small validation set; report this as preliminary generalization evidence.",
        "4. The 20 task events outside the mapped benchmark job groups were not assigned to key-strategy job groups; all 624 benchmark groups were mapped.",
        "5. Broadcast replication bytes are not directly measured in this event extraction. Do not claim replication-cost ablation is complete.",
        "6. Shuffle/CPU/imbalance values are observed outcomes, not valid pre-execution predictor inputs.",
        "7. Feature ablation table compares pre-execution feature sets; it is not a substitute for removing shuffle/replication/CPU/imbalance terms from a calibrated cost formula.",
        "8. EXACT_FREQ_SPLIT_AGG is an exact-frequency split aggregation implementation, not a claim of full BPAG-R paper reproduction.",
        "9. This Python prototype is not a Spark Catalyst rule. Catalyst integration remains a separate deliverable unless the guide approves this architecture.",
    ]
    (OUT / "cost_model_selector_report.txt").write_text("\n".join(report_lines) + "\n", encoding="utf-8")

    output_manifest = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "input_event_manifest_status": manifest.get("final_status"),
        "datasets": all_datasets,
        "oracle_groups": len(keys),
        "strategy_observations": len(rows),
        "lodo_folds": len(all_datasets),
        "lodo_mape_percent": main_metrics["lodo_mape_percent"],
        "lodo_spearman": main_metrics["lodo_spearman"],
        "selector_accuracy_percent": main_metrics["selector_accuracy_percent"],
        "mean_regret_percent": main_metrics["mean_regret_percent"],
        "groups_within_10pct_regret_percent": main_metrics["key_groups_within_10pct_regret_percent"],
        "exhaustive_winner_file_agreement": 26 - winner_mismatch,
        "output_status": "PASS" if winner_mismatch == 0 else "FAIL",
        "note": "PASS means pipeline and input consistency passed; evaluator quality targets are reported separately.",
    }
    (OUT / "cost_model_manifest.json").write_text(json.dumps(output_manifest, indent=2) + "\n", encoding="utf-8")

    print("\n========== PER-KEY COST MODEL COMPLETE ==========")
    print("Datasets:", len(all_datasets), all_datasets)
    print("Oracle groups:", len(keys))
    print("Strategy observations:", len(rows))
    print("LODO MAPE (%):", round(main_metrics["lodo_mape_percent"], 3))
    print("LODO Spearman:", round(main_metrics["lodo_spearman"], 4))
    print("Selector accuracy (%):", round(main_metrics["selector_accuracy_percent"], 2))
    print("Mean regret (%):", round(main_metrics["mean_regret_percent"], 2))
    print("Groups within 10% regret (%):", round(main_metrics["key_groups_within_10pct_regret_percent"], 2))
    print("Exhaustive winner agreement:", f"{26-winner_mismatch}/26")
    print("Outputs:", OUT)
    print("PASS: cost-model and selector artifacts generated.")
    print("NOTE: evaluator targets and limitations are stated in the report.")


if __name__ == "__main__":
    main()
