#!/usr/bin/env python3
"""BD-03 Package 22: leakage-safe workload-level cost model and selector."""
from __future__ import annotations
import csv, math, statistics
from collections import defaultdict
from pathlib import Path

STRATEGIES = ["DEFAULT", "AQE", "BROADCAST", "REPARTITION", "SALTED"]
FEATURES = ["log_input_rows", "log_estimated_join_rows", "join_arity", "log_output_groups", "log_max_to_mean_join_rows", "is_info_type_group", "is_keyword_group"]
RAW_FEATURES = ["input_rows", "estimated_join_rows", "join_arity", "output_groups", "max_to_mean_join_rows", "group_by_key"]
POSTEXEC = ["median_executor_run_time_ms", "median_executor_cpu_time_ms", "median_jvm_gc_time_ms", "median_shuffle_read_bytes", "median_shuffle_write_bytes", "median_memory_bytes_spilled", "median_disk_bytes_spilled", "median_input_bytes", "median_output_bytes", "median_peak_execution_memory_max_bytes", "median_task_max_to_median_run_time_ratio", "median_shuffle_fetch_wait_time_ms", "median_shuffle_write_time_ms"]


def read_csv(path: Path):
    if not path.is_file():
        raise FileNotFoundError(f"Required input file not found: {path}")
    with path.open(newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def write_csv(path: Path, rows: list[dict]):
    if not rows:
        raise ValueError(f"Refusing to write empty CSV: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader(); writer.writerows(rows)


def num(row, key, default=None):
    try:
        value = float(row[key])
        if not math.isfinite(value): raise ValueError
        return value
    except (KeyError, TypeError, ValueError):
        if default is not None: return float(default)
        raise ValueError(f"Invalid numeric value for {key}: {row.get(key)}")


def make_features(row):
    input_rows = num(row, "input_rows")
    est = num(row, "estimated_join_rows")
    arity = num(row, "join_arity")
    groups = num(row, "output_groups")
    skew = num(row, "max_to_mean_join_rows")
    if min(input_rows, est, arity, groups, skew) < 0:
        raise ValueError("Pre-execution feature values cannot be negative")
    key = str(row.get("group_by_key", "")).lower()
    return {
        "log_input_rows": math.log1p(input_rows),
        "log_estimated_join_rows": math.log1p(est),
        "join_arity": arity,
        "log_output_groups": math.log1p(groups),
        "log_max_to_mean_join_rows": math.log1p(skew),
        "is_info_type_group": 1.0 if key == "info_type_id" else 0.0,
        "is_keyword_group": 1.0 if key == "keyword_id" else 0.0,
    }


def validate_inputs(summary, features, benchmark, correctness, telemetry, mapping, validation):
    errors = []
    if summary.get("status") != "PASS_PACKAGE14_JOB_OPERATOR_COST_TELEMETRY":
        errors.append(f"Package14 status is not PASS: {summary.get('status')}")
    fmap = {r.get("workload"): r for r in features}
    if len(fmap) != 18 or len(features) != 18:
        errors.append(f"expected 18 unique feature workloads, got {len(fmap)} unique / {len(features)} rows")
    if len(benchmark) != 90: errors.append(f"expected 90 strategy runtime rows, got {len(benchmark)}")
    if len(correctness) != 90: errors.append(f"expected 90 correctness rows, got {len(correctness)}")
    if len(telemetry) != 90: errors.append(f"expected 90 telemetry profiles, got {len(telemetry)}")
    if len(mapping) != 540: errors.append(f"expected 540 event-action mappings, got {len(mapping)}")
    if not mapping or not all(r.get("mapping_status") == "PASS" for r in mapping): errors.append("event-action mapping is incomplete")
    if len(validation) != 5 or not all(str(r.get("passed", "")).lower() == "true" for r in validation): errors.append("event telemetry validation is incomplete")
    if set(r.get("cohort") for r in features) != {"LOW_EXPANSION", "MID_EXPANSION", "HIGH_EXPANSION"}:
        errors.append("expected LOW/MID/HIGH expansion cohorts")
    observed = defaultdict(set)
    for r in benchmark:
        w, s = r.get("workload"), r.get("strategy")
        observed[w].add(s)
        if w not in fmap: errors.append(f"runtime row references unknown workload {w}")
        if s not in STRATEGIES: errors.append(f"unknown strategy {s}")
        try:
            if int(r.get("measured_runs", 0)) != 5: errors.append(f"expected five measured runs for {w}/{s}")
            if num(r, "median_runtime_seconds") <= 0: errors.append(f"non-positive runtime for {w}/{s}")
        except ValueError as e: errors.append(str(e))
        if str(r.get("all_correct", "")).lower() != "true": errors.append(f"benchmark correctness false for {w}/{s}")
    for w in fmap:
        if observed[w] != set(STRATEGIES): errors.append(f"incomplete strategies for {w}: {sorted(observed[w])}")
    if set(observed) != set(fmap): errors.append("workload sets differ between features and runtime labels")
    checksums = defaultdict(set)
    correct_seen = set()
    for r in correctness:
        key = (r.get("workload"), r.get("strategy"))
        if key in correct_seen: errors.append(f"duplicate correctness row {key}")
        correct_seen.add(key)
        if r.get("correctness") != "PASS" or int(r.get("mismatched_groups", -1)) != 0:
            errors.append(f"correctness failure {key}")
        if r.get("reference_checksum") and r.get("candidate_checksum") != r.get("reference_checksum"):
            errors.append(f"reference/candidate checksum mismatch {key}")
        checksums[key[0]].add(r.get("candidate_checksum"))
    if len(correct_seen) != 90: errors.append("correctness row key count is not 90")
    for w, sums in checksums.items():
        if len(sums) != 1: errors.append(f"cross-strategy checksum disagreement for {w}")
    if len(telemetry) and any(str(r.get("all_actions_mapped", "")).lower() != "true" for r in telemetry):
        errors.append("telemetry profiles report unmapped actions")
    # Explicitly reject telemetry columns being used to construct predictors.
    if set(FEATURES) & set(POSTEXEC): errors.append("post-execution field leaked into model feature list")
    return errors


def solve_linear(a, b):
    n = len(b); m = [list(map(float, a[i])) + [float(b[i])] for i in range(n)]
    for col in range(n):
        pivot = max(range(col, n), key=lambda r: abs(m[r][col]))
        if abs(m[pivot][col]) < 1e-12: m[pivot][col] += 1e-8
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


def fit_ridge(rows, ridge=1.0):
    if len(rows) < 2: raise ValueError("At least two training rows are required")
    p = len(FEATURES)
    cols = [[num(r, k) for r in rows] for k in FEATURES]
    means = [statistics.mean(c) for c in cols]
    stds = [statistics.pstdev(c) or 1.0 for c in cols]
    xs, ys = [], []
    for r in rows:
        xs.append([1.0] + [(num(r, k) - means[i]) / stds[i] for i, k in enumerate(FEATURES)])
        target = num(r, "median_runtime_seconds")
        if target <= 0: raise ValueError("Runtime target must be positive")
        ys.append(math.log(target))
    xtx = [[sum(x[i] * x[j] for x in xs) for j in range(p + 1)] for i in range(p + 1)]
    xty = [sum(x[i] * y for x, y in zip(xs, ys)) for i in range(p + 1)]
    for i in range(1, p + 1): xtx[i][i] += ridge
    return {"features": FEATURES, "means": means, "stds": stds, "beta": solve_linear(xtx, xty), "ridge_lambda": ridge}


def predict_ridge(model, feature_row):
    x = [1.0] + [(num(feature_row, k) - model["means"][i]) / model["stds"][i] for i, k in enumerate(FEATURES)]
    z = sum(a * b for a, b in zip(model["beta"], x))
    return math.exp(max(-20.0, min(20.0, z)))


def rankdata(values):
    order = sorted(range(len(values)), key=lambda i: values[i]); ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i + 1
        while j < len(order) and values[order[j]] == values[order[i]]: j += 1
        rank = (i + 1 + j) / 2.0
        for k in range(i, j): ranks[order[k]] = rank
        i = j
    return ranks


def spearman(xs, ys):
    if len(xs) != len(ys) or len(xs) < 2: return 0.0
    rx, ry = rankdata(xs), rankdata(ys)
    mx, my = statistics.mean(rx), statistics.mean(ry)
    den = math.sqrt(sum((v-mx)**2 for v in rx) * sum((v-my)**2 for v in ry))
    return sum((a-mx)*(b-my) for a,b in zip(rx,ry))/den if den else 0.0


def aggregate_model_metrics(pred_rows):
    out = []
    for strategy in STRATEGIES:
        rows = [r for r in pred_rows if r["strategy"] == strategy]
        actual = [float(r["actual_runtime_seconds"]) for r in rows]
        pred = [float(r["predicted_runtime_seconds"]) for r in rows]
        errors = [abs(p-a)/a*100.0 for a,p in zip(actual,pred)]
        base = [float(r["baseline_predicted_runtime_seconds"]) for r in rows]
        base_err = [abs(p-a)/a*100.0 for a,p in zip(actual,base)]
        mape = statistics.mean(errors)
        rho = spearman(actual, pred)
        out.append({"strategy": strategy, "heldout_rows": len(rows), "mape_pct": mape,
            "spearman_runtime": rho, "median_ape_pct": statistics.median(errors),
            "baseline_train_median_mape_pct": statistics.mean(base_err),
            "mape_target_25pct": mape <= 25.0, "spearman_target_0_80": rho >= 0.80,
            "predictors": "PREEXEC_ONLY", "ridge_lambda": 1.0})
    return out


def run_loco(features, summaries):
    by_summary = {(r["workload"], r["strategy"]): r for r in summaries}
    cohorts = sorted({r["cohort"] for r in features})
    pred_rows, selector_rows, fold_rows, coefficient_rows = [], [], [], []
    for heldout in cohorts:
        train_f = [r for r in features if r["cohort"] != heldout]
        test_f = [r for r in features if r["cohort"] == heldout]
        if not train_f or not test_f: raise ValueError(f"Empty cohort split: {heldout}")
        pred_by = {}
        train_policy_scores = {}
        models = {}
        for strategy in STRATEGIES:
            train_rows = [{**make_features(f), "median_runtime_seconds": by_summary[(f["workload"], strategy)]["median_runtime_seconds"]} for f in train_f]
            models[strategy] = fit_ridge(train_rows)
            train_policy_scores[strategy] = statistics.mean(num(r, "median_runtime_seconds") for r in train_rows)
            for i, feature in enumerate(FEATURES):
                coefficient_rows.append({"held_out_cohort": heldout, "strategy": strategy,
                    "feature": feature, "standardized_coefficient": models[strategy]["beta"][i+1],
                    "training_rows": len(train_f), "postexec_feature_used": False})
            base_pred = statistics.median(num(r, "median_runtime_seconds") for r in train_rows)
            for f in test_f:
                actual = num(by_summary[(f["workload"], strategy)], "median_runtime_seconds")
                feat = make_features(f)
                predicted = predict_ridge(models[strategy], feat)
                pred_by[(f["workload"], strategy)] = predicted
                pred_rows.append({"held_out_cohort": heldout, "workload": f["workload"], "strategy": strategy,
                    "actual_runtime_seconds": actual, "predicted_runtime_seconds": predicted,
                    "absolute_percentage_error": abs(predicted-actual)/actual*100.0,
                    "baseline_predicted_runtime_seconds": base_pred,
                    "baseline_absolute_percentage_error": abs(base_pred-actual)/actual*100.0,
                    "training_workloads": len(train_f), "preexec_only": True})
        training_policy = min(STRATEGIES, key=lambda s: (train_policy_scores[s], STRATEGIES.index(s)))
        for f in test_f:
            actuals = {s: num(by_summary[(f["workload"], s)], "median_runtime_seconds") for s in STRATEGIES}
            winner = min(STRATEGIES, key=lambda s: (actuals[s], STRATEGIES.index(s)))
            selected = min(STRATEGIES, key=lambda s: (pred_by[(f["workload"], s)], STRATEGIES.index(s)))
            best = actuals[winner]
            regret = (actuals[selected] / best - 1.0) * 100.0
            base_regret = (actuals[training_policy] / best - 1.0) * 100.0
            ordered = sorted((pred_by[(f["workload"], s)], s) for s in STRATEGIES)
            gap_pct = (ordered[1][0] / max(ordered[0][0], 1e-12) - 1.0) * 100.0
            selector_rows.append({"held_out_cohort": heldout, "workload": f["workload"],
                "selected_strategy": selected, "actual_winner": winner,
                "selected_predicted_runtime_seconds": pred_by[(f["workload"], selected)],
                "selected_actual_runtime_seconds": actuals[selected], "best_actual_runtime_seconds": best,
                "selected_regret_pct": regret, "exact_winner": selected == winner,
                "within_10pct": regret <= 10.0 + 1e-9, "prediction_gap_pct": gap_pct,
                "training_policy_strategy": training_policy, "training_policy_regret_pct": base_regret,
                "training_policy_within_10pct": base_regret <= 10.0 + 1e-9})
        fold_rows.append({"held_out_cohort": heldout, "training_workload_count": len(train_f),
            "test_workload_count": len(test_f), "training_policy_strategy": training_policy,
            "model_exact_wins": sum(r["held_out_cohort"] == heldout and r["exact_winner"] for r in selector_rows),
            "model_within_10pct": sum(r["held_out_cohort"] == heldout and r["within_10pct"] for r in selector_rows),
            "model_mean_regret_pct": statistics.mean(r["selected_regret_pct"] for r in selector_rows if r["held_out_cohort"] == heldout),
            "policy_mean_regret_pct": statistics.mean(r["training_policy_regret_pct"] for r in selector_rows if r["held_out_cohort"] == heldout)})
    return pred_rows, selector_rows, fold_rows, coefficient_rows


def selector_metrics(rows, strategy_key="selected_strategy", regret_key="selected_regret_pct"):
    n = len(rows)
    regrets = [float(r[regret_key]) for r in rows]
    exact = sum(r[strategy_key] == r["actual_winner"] for r in rows)
    within = sum(v <= 10.0 + 1e-9 for v in regrets)
    return {"workload_count": n, "exact_winner_count": exact,
        "exact_winner_accuracy_pct": 100.0*exact/n if n else 0.0,
        "within_10pct_count": within, "within_10pct_pct": 100.0*within/n if n else 0.0,
        "mean_regret_pct": statistics.mean(regrets) if regrets else None,
        "max_regret_pct": max(regrets) if regrets else None}


def fit_final_bundle(features, summaries):
    by = {(r["workload"], r["strategy"]): r for r in summaries}
    bundle = {"model_name": "BD03_PACKAGE22_PER_STRATEGY_RIDGE", "model_type": "ridge regression on log median runtime",
        "ridge_lambda": 1.0, "features": FEATURES, "strategies": {},
        "training_design": "fit on all 18 Package14 JOB workload instances after grouped holdout evaluation",
        "validation_design": "leave-one-expansion-cohort-out; held-out fold metrics reported separately",
        "predictor_policy": "pre-execution features only; post-execution telemetry excluded",
        "scope_warning": "workload-level prototype; not per-key or Catalyst selector; SALTED is not BPAG-R"}
    for s in STRATEGIES:
        rows = [{**make_features(f), "median_runtime_seconds": by[(f["workload"], s)]["median_runtime_seconds"]} for f in features]
        m = fit_ridge(rows)
        ranges = {k: [min(num(r, k) for r in rows), max(num(r, k) for r in rows)] for k in FEATURES}
        bundle["strategies"][s] = {**m, "training_feature_ranges": ranges}
    return bundle


def workload_selector_summary(rows):
    return [{"metric": k, "value": v} for k, v in rows.items()]
