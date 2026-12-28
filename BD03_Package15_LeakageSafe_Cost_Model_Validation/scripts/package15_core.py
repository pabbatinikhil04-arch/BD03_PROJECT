#!/usr/bin/env python3
"""Leakage-safe, dependency-free cost-model validation helpers for BD-03."""
from __future__ import annotations
import csv, math, statistics
from collections import defaultdict
from pathlib import Path

STRATEGIES = ["DEFAULT", "AQE", "BROADCAST", "REPARTITION", "SALTED"]
COHORTS = ["LOW_EXPANSION", "MID_EXPANSION", "HIGH_EXPANSION"]
PREEXEC_FEATURES = [
    "log_input_rows", "log_estimated_join_rows", "join_arity",
    "log_output_groups", "log_max_to_mean_join_rows",
    "is_info_type_group", "is_keyword_group",
]
POSTEXEC_FIELDS = [
    "median_executor_run_time_ms", "median_executor_cpu_time_ms", "median_jvm_gc_time_ms",
    "median_shuffle_read_bytes", "median_shuffle_write_bytes", "median_memory_bytes_spilled",
    "median_disk_bytes_spilled", "median_input_bytes", "median_output_bytes",
    "median_peak_execution_memory_max_bytes", "median_task_max_to_median_run_time_ratio",
    "median_shuffle_fetch_wait_time_ms", "median_shuffle_write_time_ms",
]


def read_csv(path: Path):
    with path.open(newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def write_csv(path: Path, rows: list[dict]):
    if not rows:
        raise ValueError(f"Refusing to write empty CSV: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader(); w.writerows(rows)


def fnum(row, key, default=None):
    try:
        x = float(row[key])
        if not math.isfinite(x):
            raise ValueError
        return x
    except (KeyError, TypeError, ValueError):
        if default is not None: return default
        raise ValueError(f"Invalid numeric value for {key}: {row.get(key)}")


def make_features(row):
    input_rows = fnum(row, "input_rows")
    est = fnum(row, "estimated_join_rows")
    arity = fnum(row, "join_arity")
    groups = fnum(row, "output_groups")
    skew = fnum(row, "max_to_mean_join_rows")
    if min(input_rows, est, arity, groups, skew) < 0:
        raise ValueError("Negative pre-execution feature")
    key = str(row["group_by_key"]).lower()
    return {
        "log_input_rows": math.log1p(input_rows),
        "log_estimated_join_rows": math.log1p(est),
        "join_arity": arity,
        "log_output_groups": math.log1p(groups),
        "log_max_to_mean_join_rows": math.log1p(skew),
        "is_info_type_group": 1.0 if key == "info_type_id" else 0.0,
        "is_keyword_group": 1.0 if key == "keyword_id" else 0.0,
    }


def validate_inputs(features, summaries, correctness, telemetry, mapping_audit, telemetry_validation):
    errors = []
    fm = {r["workload"]: r for r in features}
    if len(fm) != 18: errors.append(f"expected 18 unique workloads, found {len(fm)}")
    if len(features) != len(fm): errors.append("duplicate workload feature rows")
    if len(summaries) != 90: errors.append(f"expected 90 strategy summary rows, found {len(summaries)}")
    if len(correctness) != 90: errors.append(f"expected 90 correctness rows, found {len(correctness)}")
    if len(telemetry) != 90: errors.append(f"expected 90 measured telemetry profiles, found {len(telemetry)}")
    if len(mapping_audit) != 540: errors.append(f"expected 540 action mapping rows, found {len(mapping_audit)}")
    if not all(r.get("mapping_status") == "PASS" for r in mapping_audit): errors.append("one or more action mapping rows did not PASS")
    if not all(str(r.get("all_actions_mapped", "")).lower() == "true" for r in telemetry): errors.append("one or more strategy telemetry profiles are incomplete")
    if len(telemetry_validation) != 5 or not all(str(r.get("passed", "")).lower() == "true" for r in telemetry_validation):
        errors.append("Package 14 event telemetry validation is incomplete or failed")
    by_workload = defaultdict(set)
    for r in summaries:
        by_workload[r["workload"]].add(r["strategy"])
        if r["strategy"] not in STRATEGIES: errors.append(f"unexpected strategy {r['strategy']}")
        if int(r["measured_runs"]) != 5: errors.append(f"wrong measured-run count for {r['workload']}/{r['strategy']}")
        if str(r["all_correct"]).lower() != "true": errors.append(f"benchmark correctness false for {r['workload']}/{r['strategy']}")
        if fnum(r, "median_runtime_seconds") <= 0: errors.append("non-positive runtime label")
        if r["workload"] not in fm: errors.append(f"summary references unknown workload {r['workload']}")
    for w in fm:
        if by_workload[w] != set(STRATEGIES): errors.append(f"incomplete strategy set for {w}")
    if set(by_workload) != set(fm): errors.append("feature and benchmark workload sets differ")
    for r in correctness:
        if r.get("correctness") != "PASS" or int(r.get("mismatched_groups", -1)) != 0:
            errors.append(f"correctness failure in {r.get('workload')}/{r.get('strategy')}")
    # Check checksums per workload: the strategies must match the same default reference.
    sums = defaultdict(set)
    for r in correctness: sums[r["workload"]].add(r.get("candidate_checksum"))
    for w, vals in sums.items():
        if len(vals) != 1: errors.append(f"cross-strategy output checksum disagreement for {w}")
    return errors


def _solve_linear(a, b):
    """Small dense Gaussian elimination with partial pivoting."""
    n = len(b)
    m = [list(map(float, a[i])) + [float(b[i])] for i in range(n)]
    for col in range(n):
        pivot = max(range(col, n), key=lambda r: abs(m[r][col]))
        if abs(m[pivot][col]) < 1e-12:
            m[pivot][col] += 1e-8
        if pivot != col: m[col], m[pivot] = m[pivot], m[col]
        div = m[col][col]
        if abs(div) < 1e-15: raise ArithmeticError("Singular ridge system")
        for j in range(col, n + 1): m[col][j] /= div
        for r in range(n):
            if r == col: continue
            factor = m[r][col]
            if factor:
                for j in range(col, n + 1): m[r][j] -= factor * m[col][j]
    return [m[i][n] for i in range(n)]


def fit_ridge(train, ridge=1.0):
    """Fit log-runtime ridge regression; scaling is learned only from training rows."""
    p = len(PREEXEC_FEATURES)
    cols = [[fnum(r, c) for r in train] for c in PREEXEC_FEATURES]
    means = [statistics.mean(c) for c in cols]
    stds = [statistics.pstdev(c) or 1.0 for c in cols]
    xs, ys = [], []
    for r in train:
        xs.append([1.0] + [(fnum(r, k) - means[i]) / stds[i] for i, k in enumerate(PREEXEC_FEATURES)])
        ys.append(math.log(fnum(r, "median_runtime_seconds")))
    xtx = [[sum(x[i] * x[j] for x in xs) for j in range(p + 1)] for i in range(p + 1)]
    xty = [sum(x[i] * y for x, y in zip(xs, ys)) for i in range(p + 1)]
    for i in range(1, p + 1): xtx[i][i] += ridge
    beta = _solve_linear(xtx, xty)
    return {"means": means, "stds": stds, "beta": beta}


def predict_ridge(model, row):
    x = [1.0] + [(fnum(row, k) - model["means"][i]) / model["stds"][i] for i, k in enumerate(PREEXEC_FEATURES)]
    log_y = sum(a * b for a, b in zip(model["beta"], x))
    return math.exp(max(-20.0, min(20.0, log_y)))


def spearman(xs, ys):
    def ranks(v):
        order = sorted(range(len(v)), key=lambda i: v[i]); out = [0.0] * len(v)
        i = 0
        while i < len(v):
            j = i + 1
            while j < len(v) and v[order[j]] == v[order[i]]: j += 1
            rank = (i + 1 + j) / 2.0
            for k in range(i, j): out[order[k]] = rank
            i = j
        return out
    rx, ry = ranks(xs), ranks(ys)
    mx, my = statistics.mean(rx), statistics.mean(ry)
    den = math.sqrt(sum((v-mx)**2 for v in rx) * sum((v-my)**2 for v in ry))
    return sum((a-mx)*(b-my) for a,b in zip(rx,ry))/den if den else 0.0


def policy_metrics(pred_rows):
    n = len(pred_rows)
    if not n: raise ValueError("No selector prediction rows")
    exact = sum(r["selected_strategy"] == r["actual_winner"] for r in pred_rows)
    within = sum(float(r["selected_regret_pct"]) <= 10.0 for r in pred_rows)
    regrets = [float(r["selected_regret_pct"]) for r in pred_rows]
    return {"workload_count": n, "exact_wins": exact,
            "exact_winner_accuracy_pct": 100.0*exact/n,
            "within_10pct_count": within, "within_10pct_pct": 100.0*within/n,
            "mean_regret_pct": statistics.mean(regrets), "max_regret_pct": max(regrets)}


def run_loco(features, summaries):
    feature_by_workload = {r["workload"]: r for r in features}
    summary_by = {(r["workload"], r["strategy"]): r for r in summaries}
    pred_rows, selector_rows, fold_rows, model_rows = [], [], [], []
    for holdout in COHORTS:
        train_workloads = [r for r in features if r["cohort"] != holdout]
        test_workloads = [r for r in features if r["cohort"] == holdout]
        if len(train_workloads) != 12 or len(test_workloads) != 6:
            raise ValueError(f"Unexpected LOCO split for {holdout}: train={len(train_workloads)} test={len(test_workloads)}")
        predicted = {}
        for strategy in STRATEGIES:
            train = []
            for f in train_workloads:
                s = summary_by[(f["workload"], strategy)]
                train.append({**make_features(f), "median_runtime_seconds": s["median_runtime_seconds"]})
            model = fit_ridge(train)
            actuals, preds = [], []
            for f in test_workloads:
                s = summary_by[(f["workload"], strategy)]
                y = fnum(s, "median_runtime_seconds")
                xrow = make_features(f)
                yhat = predict_ridge(model, xrow)
                predicted[(f["workload"], strategy)] = yhat
                err = abs(yhat-y)/y*100.0
                pred_rows.append({"held_out_cohort": holdout, "workload": f["workload"], "strategy": strategy,
                    "actual_median_runtime_seconds": y, "predicted_median_runtime_seconds": yhat,
                    "absolute_percentage_error": err, "preexec_feature_only": True})
                actuals.append(y); preds.append(yhat)
            model_rows.append({"held_out_cohort": holdout, "strategy": strategy,
                "test_rows": len(test_workloads), "mape_pct": statistics.mean(abs(p-a)/a*100 for a,p in zip(actuals,preds)),
                "spearman_runtime": spearman(actuals, preds), "ridge_lambda": 1.0,
                "predictor_source": "Package14 workload_features.csv only"})
        fold_selectors = []
        for f in test_workloads:
            actual = {s: fnum(summary_by[(f["workload"], s)], "median_runtime_seconds") for s in STRATEGIES}
            actual_winner = min(STRATEGIES, key=lambda s: actual[s])
            selected = min(STRATEGIES, key=lambda s: predicted[(f["workload"], s)])
            best = actual[actual_winner]
            regret = (actual[selected] / best - 1.0) * 100.0
            row = {"held_out_cohort": holdout, "workload": f["workload"], "selected_strategy": selected,
                "actual_winner": actual_winner, "selected_runtime_seconds": actual[selected],
                "best_runtime_seconds": best, "selected_regret_pct": regret,
                "exact_winner": selected == actual_winner, "within_10pct": regret <= 10.0}
            selector_rows.append(row); fold_selectors.append(row)
        met = policy_metrics(fold_selectors)
        fold_rows.append({"held_out_cohort": holdout, **met,
            "training_workloads": len(train_workloads), "test_workloads": len(test_workloads),
            "training_cohorts": ";".join(c for c in COHORTS if c != holdout)})
    return pred_rows, selector_rows, fold_rows, model_rows


def build_training_dataset(features, summaries):
    fm = {r["workload"]: r for r in features}
    rows = []
    for s in summaries:
        f = fm[s["workload"]]
        rows.append({"workload": s["workload"], "cohort": f["cohort"], "strategy": s["strategy"],
            **make_features(f), "median_runtime_seconds": fnum(s, "median_runtime_seconds"),
            "runtime_label_source": "Package14 measured-action summary"})
    return rows


def build_telemetry_quality(telemetry):
    fields = ["median_executor_run_time_ms", "median_executor_cpu_time_ms", "median_jvm_gc_time_ms",
        "median_shuffle_read_bytes", "median_shuffle_write_bytes", "median_memory_bytes_spilled",
        "median_disk_bytes_spilled", "median_input_bytes", "median_output_bytes",
        "median_peak_execution_memory_max_bytes", "median_task_max_to_median_run_time_ratio",
        "median_shuffle_fetch_wait_time_ms", "median_shuffle_write_time_ms"]
    rows = []
    for field in fields:
        vals = [fnum(r, field, 0.0) for r in telemetry]
        uniq = len(set(vals)); nonzero = sum(v != 0 for v in vals)
        rows.append({"telemetry_field": field, "row_count": len(vals), "nonzero_rows": nonzero,
            "unique_values": uniq, "minimum": min(vals), "median": statistics.median(vals), "maximum": max(vals),
            "variation_status": "CONSTANT_OR_ZERO_REVIEW" if uniq <= 1 or nonzero == 0 else "VARIES",
            "allowed_as_preexecution_predictor": False})
    return rows


def build_leakage_audit():
    rows = []
    for field in PREEXEC_FEATURES:
        rows.append({"field": field, "source": "Package14 workload_features.csv", "role": "PRE_EXECUTION_PREDICTOR",
            "included_in_model": True, "reason": "Available from workload statistics before executing the candidate strategy."})
    rows.append({"field": "median_runtime_seconds", "source": "Package14 multiway_benchmark_summary.csv", "role": "SUPERVISED_TARGET",
        "included_in_model": False, "reason": "Observed runtime is the prediction target, never an input feature."})
    for field in POSTEXEC_FIELDS:
        rows.append({"field": field, "source": "Package14 strategy_cost_component_profiles.csv", "role": "POST_EXECUTION_DIAGNOSTIC",
            "included_in_model": False, "reason": "Measured after execution; excluded to prevent target leakage."})
    return rows
