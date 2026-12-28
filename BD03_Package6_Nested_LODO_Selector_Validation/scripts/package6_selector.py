#!/usr/bin/env python3
"""Package 6: nested dataset-holdout selector evaluation plus Package 5 salt audit.

Consumes Package 1 pre-execution feature tables and Package 5 strategy summaries.
No Spark workload is launched. The outer LODO fold holds out an entire dataset;
Ridge alpha is selected using only inner LODO folds from the remaining datasets.
Observed runtimes are targets/labels only and never enter inference features.
"""
from __future__ import annotations
import csv, json, math, statistics, sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

ROOT = Path.cwd()
P1_ROOT = ROOT / "results/package1_cost_model_completion_v1"
P5_ROOT = ROOT / "results/skew_aware_aggregation_v1"
OUT_ROOT = ROOT / "results/package6_nested_lodo_selector_v1"
ALPHAS = (0.01, 0.1, 1.0, 10.0, 100.0)
STRATEGIES = ("NO_CHANGE", "BROADCAST", "SALTING", "SPLIT")
FORBIDDEN = {
    "actual_median_seconds", "shuffle_read_bytes", "shuffle_write_bytes",
    "executor_cpu_time_ns", "executor_run_time_ms", "memory_bytes_spilled",
    "disk_bytes_spilled", "jvm_gc_time_ms", "max_peak_execution_memory_bytes",
}


def read_csv(path: Path):
    if not path.is_file():
        raise FileNotFoundError(f"Required CSV not found: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            raise ValueError(f"Missing CSV header: {path}")
        return list(reader), list(reader.fieldnames)


def write_csv(path: Path, rows, columns=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if columns is None:
        columns = list(rows[0].keys()) if rows else []
    if not columns:
        raise ValueError(f"Cannot write CSV without columns: {path}")
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def as_float(row, field):
    try:
        v = float(row[field])
    except Exception as exc:
        raise ValueError(f"Invalid {field}={row.get(field)!r}") from exc
    if not math.isfinite(v):
        raise ValueError(f"Non-finite {field}={v}")
    return v


def latest_run(base: Path, required_name: str) -> Path:
    candidates = [p for p in base.glob("run_*") if (p / required_name).is_file()]
    if not candidates:
        raise FileNotFoundError(
            f"No completed run containing {required_name} under {base}. "
            "Run the corresponding earlier package first."
        )
    return max(candidates, key=lambda p: (p.name, p.stat().st_mtime_ns))


def feature_vector(r):
    # Strictly pre-execution feature columns from Package 1.
    raw = {
        "log_shuffle_proxy": math.log1p(as_float(r, "estimated_shuffle_bytes_proxy")),
        "log_cpu_proxy": math.log1p(as_float(r, "estimated_cpu_work_proxy")),
        "log_replication_proxy": math.log1p(as_float(r, "estimated_broadcast_replication_bytes")),
        "log_imbalance_proxy": math.log1p(as_float(r, "estimated_imbalance_proxy")),
        "log_frequency": math.log1p(as_float(r, "estimated_frequency")),
        "frequency_share": as_float(r, "estimated_frequency_share"),
        "log_dataset_rows": math.log1p(as_float(r, "dataset_rows")),
        "log_hhi_scaled": math.log1p(as_float(r, "dataset_hhi") * 1e6),
        "dataset_top1_share": as_float(r, "dataset_top1_share"),
    }
    strat = r["strategy"].strip().upper()
    for s in ("BROADCAST", "SALTING", "SPLIT"):
        raw[f"strategy_{s.lower()}"] = 1.0 if strat == s else 0.0
    return [raw[k] for k in raw], list(raw)


def ridge_fit(x, y, alpha):
    x = np.asarray(x, dtype=float); y = np.asarray(y, dtype=float)
    if x.ndim != 2 or len(x) != len(y) or len(y) < 4:
        raise ValueError("Insufficient training data for Ridge fit")
    mu = x.mean(axis=0); sd = x.std(axis=0); sd[sd < 1e-12] = 1.0
    z = (x - mu) / sd
    d = np.column_stack([np.ones(len(z)), z])
    penalty = np.eye(d.shape[1]) * float(alpha); penalty[0, 0] = 0.0
    beta = np.linalg.solve(d.T @ d + penalty, d.T @ y)
    return mu, sd, beta


def ridge_predict(model, x):
    mu, sd, beta = model
    x = np.asarray(x, dtype=float)
    d = np.column_stack([np.ones(len(x)), (x - mu) / sd])
    return np.exp(np.clip(d @ beta, -20, 20))


def ranks(v):
    order = sorted(range(len(v)), key=lambda i: v[i]); out = [0.0] * len(v); i = 0
    while i < len(order):
        j = i + 1
        while j < len(order) and v[order[j]] == v[order[i]]: j += 1
        r = ((i + 1) + j) / 2.0
        for k in range(i, j): out[order[k]] = r
        i = j
    return out


def spearman(a, b):
    if len(a) < 2: return float("nan")
    ra = np.asarray(ranks(list(a))); rb = np.asarray(ranks(list(b)))
    if np.std(ra) == 0 or np.std(rb) == 0: return float("nan")
    return float(np.corrcoef(ra, rb)[0, 1])


def grouped(rows):
    d = defaultdict(list)
    for r in rows: d[(r["dataset"], str(r["key"]))].append(r)
    for g, vals in d.items():
        got = {r["strategy"].strip().upper() for r in vals}
        if got != set(STRATEGIES) or len(vals) != 4:
            raise ValueError(f"Group {g} must have exactly four strategy rows; got {sorted(got)}")
        for r in vals:
            if as_float(r, "actual_median_seconds") <= 0:
                raise ValueError("actual_median_seconds must be positive")
    return d


def inner_tune(train_rows, train_datasets):
    """Tune alpha via inner LODO MAPE using only the outer-fold training datasets."""
    trace = []
    for alpha in ALPHAS:
        actual, predicted = [], []
        for inner_hold in train_datasets:
            inner_train = [r for r in train_rows if r["dataset"] != inner_hold]
            inner_test = [r for r in train_rows if r["dataset"] == inner_hold]
            if len({r["dataset"] for r in inner_train}) < 1 or len(inner_test) == 0:
                continue
            xtr = [feature_vector(r)[0] for r in inner_train]
            ytr = [math.log(as_float(r, "actual_median_seconds")) for r in inner_train]
            model = ridge_fit(xtr, ytr, alpha)
            pp = ridge_predict(model, [feature_vector(r)[0] for r in inner_test])
            for r, p in zip(inner_test, pp):
                actual.append(as_float(r, "actual_median_seconds")); predicted.append(float(p))
        mape = float(np.mean(np.abs(np.asarray(predicted) - np.asarray(actual)) / np.asarray(actual)) * 100.0) if actual else float("inf")
        trace.append({"alpha": alpha, "inner_lodo_mape_percent": mape, "inner_prediction_rows": len(actual)})
    valid = [r for r in trace if math.isfinite(r["inner_lodo_mape_percent"])]
    if not valid: raise ValueError("Could not tune alpha inside outer training fold")
    best = min(valid, key=lambda r: (r["inner_lodo_mape_percent"], r["alpha"]))
    return float(best["alpha"]), trace


def evaluate_campaign(rows, campaign):
    groups = grouped(rows)
    datasets = sorted({r["dataset"] for r in rows})
    if len(datasets) < 3:
        raise ValueError(f"Expected at least 3 datasets for nested LODO, found {datasets}")
    pred_rows, decisions, query_decisions, tuning_rows = [], [], [], []
    for held in datasets:
        train = [r for r in rows if r["dataset"] != held]
        test = [r for r in rows if r["dataset"] == held]
        train_ds = sorted({r["dataset"] for r in train})
        alpha, trace = inner_tune(train, train_ds)
        for t in trace:
            tuning_rows.append({"campaign": campaign, "outer_held_out_dataset": held, **t, "selected_alpha": alpha})
        model = ridge_fit([feature_vector(r)[0] for r in train], [math.log(as_float(r, "actual_median_seconds")) for r in train], alpha)
        pp = ridge_predict(model, [feature_vector(r)[0] for r in test])
        local = defaultdict(list)
        for r, p in zip(test, pp):
            actual = as_float(r, "actual_median_seconds")
            pr = {"campaign": campaign, "held_out_dataset": held, "dataset": r["dataset"], "key": str(r["key"]), "strategy": r["strategy"].upper(), "actual_median_seconds": actual, "predicted_seconds_nested_lodo": float(p), "absolute_percentage_error": abs(float(p)-actual)/actual*100.0, "selected_alpha": alpha}
            pred_rows.append(pr); local[(r["dataset"], str(r["key"]))].append(pr)
        actual_lookup = {(r["dataset"], str(r["key"]), r["strategy"].upper()): as_float(r, "actual_median_seconds") for r in test}
        for (ds, key), g in sorted(local.items()):
            chosen = min(g, key=lambda z: z["predicted_seconds_nested_lodo"])
            best = min(STRATEGIES, key=lambda s: actual_lookup[(ds, key, s)])
            chosen_actual = actual_lookup[(ds, key, chosen["strategy"])]
            best_actual = actual_lookup[(ds, key, best)]
            decisions.append({"campaign": campaign, "held_out_dataset": held, "dataset": ds, "key": key, "predicted_strategy": chosen["strategy"], "exhaustive_best_strategy": best, "choice_correct": chosen["strategy"] == best, "chosen_actual_seconds": chosen_actual, "best_actual_seconds": best_actual, "regret_percent": (chosen_actual/best_actual-1)*100.0})
        # One strategy for the whole held-out query: aggregate predicted and actual cost across keys.
        sum_pred = {s: sum(z["predicted_seconds_nested_lodo"] for z in pred_rows if z["held_out_dataset"] == held and z["strategy"] == s) for s in STRATEGIES}
        sum_actual = {s: sum(actual_lookup[(ds, key, s)] for (ds, key) in local) for s in STRATEGIES}
        qchoice = min(STRATEGIES, key=lambda s: sum_pred[s]); qbest = min(STRATEGIES, key=lambda s: sum_actual[s])
        query_decisions.append({"campaign": campaign, "held_out_dataset": held, "predicted_query_strategy": qchoice, "exhaustive_best_query_strategy": qbest, "query_choice_correct": qchoice == qbest, "predicted_aggregate_seconds": sum_pred[qchoice], "actual_chosen_aggregate_seconds": sum_actual[qchoice], "actual_best_aggregate_seconds": sum_actual[qbest], "query_regret_percent": (sum_actual[qchoice]/sum_actual[qbest]-1)*100.0})

    actual = [r["actual_median_seconds"] for r in pred_rows]; predicted = [r["predicted_seconds_nested_lodo"] for r in pred_rows]
    mape = float(np.mean(np.abs(np.asarray(predicted)-np.asarray(actual))/np.asarray(actual))*100.0)
    decisions_regret = [r["regret_percent"] for r in decisions]
    metrics = {
        "campaign": campaign, "method": "NESTED_LODO_RIDGE_ALPHA_TUNING",
        "outer_datasets": len(datasets), "prediction_rows": len(pred_rows), "key_groups": len(decisions),
        "mape_percent": mape, "spearman": spearman(actual, predicted),
        "selector_accuracy_percent": 100.0*sum(r["choice_correct"] for r in decisions)/max(1,len(decisions)),
        "mean_regret_percent": float(statistics.mean(decisions_regret)) if decisions_regret else float("nan"),
        "groups_within_10pct_regret_percent": 100.0*sum(x <= 10 for x in decisions_regret)/max(1,len(decisions_regret)),
        "per_query_accuracy_percent": 100.0*sum(r["query_choice_correct"] for r in query_decisions)/max(1,len(query_decisions)),
        "per_query_mean_regret_percent": float(statistics.mean(r["query_regret_percent"] for r in query_decisions)) if query_decisions else float("nan"),
    }
    return pred_rows, decisions, query_decisions, tuning_rows, metrics


def policy_baselines(rows, campaign):
    groups = grouped(rows); datasets = sorted({r["dataset"] for r in rows}); out=[]
    for held in datasets:
        train=[r for r in rows if r["dataset"] != held]
        test=[r for r in rows if r["dataset"] == held]
        global_strategy=min(STRATEGIES, key=lambda s: statistics.mean(as_float(r,"actual_median_seconds") for r in train if r["strategy"].upper()==s))
        look={(r["dataset"],str(r["key"]),r["strategy"].upper()):as_float(r,"actual_median_seconds") for r in test}
        for policy in (*STRATEGIES,"TRAINING_GLOBAL_STRATEGY"):
            selected=global_strategy if policy=="TRAINING_GLOBAL_STRATEGY" else policy
            regrets=[]; correct=0; n=0
            for (ds,key),_ in sorted((k,v) for k,v in groups.items() if k[0]==held):
                best=min(STRATEGIES,key=lambda s:look[(ds,key,s)])
                regrets.append((look[(ds,key,selected)]/look[(ds,key,best)]-1)*100)
                correct += selected==best; n+=1
            out.append({"campaign":campaign,"held_out_dataset":held,"policy":policy,"strategy_used":selected,"key_groups":n,"selector_accuracy_percent":100*correct/max(1,n),"mean_regret_percent":statistics.mean(regrets) if regrets else 0.0,"groups_within_10pct_regret_percent":100*sum(x<=10 for x in regrets)/max(1,len(regrets))})
    return out


def load_package5_calibration():
    p5 = latest_run(P5_ROOT, "strategy_summary.csv")
    summary, cols = read_csv(p5 / "strategy_summary.csv")
    required={"dataset","strategy","median_runtime_seconds","median_first_shuffle_max_to_median_ratio"}
    if required-set(cols): raise ValueError(f"Package 5 summary missing columns: {sorted(required-set(cols))}")
    by={}
    for r in summary: by[(r["dataset"],r["strategy"])]=r
    out=[]
    for ds in sorted({r["dataset"] for r in summary}):
        base=by.get((ds,"SPARK_DEFAULT_REDUCEBYKEY")); sampled=by.get((ds,"SAMPLED_HEAVY_KEY_SALT_8")); oracle=by.get((ds,"ORACLE_HEAVY_KEY_SALT_8_DIAGNOSTIC"))
        if not base or not sampled or not oracle: raise ValueError(f"Missing Package 5 comparison strategy rows for {ds}")
        b=float(base["median_runtime_seconds"]); sb=float(sampled["median_runtime_seconds"]); ob=float(oracle["median_runtime_seconds"])
        br=float(base["median_first_shuffle_max_to_median_ratio"]); sr=float(sampled["median_first_shuffle_max_to_median_ratio"])
        out.append({"dataset":ds,"default_median_seconds":b,"sampled_salt_median_seconds":sb,"sampled_salt_runtime_delta_percent":(sb/b-1)*100,"oracle_salt_median_seconds":ob,"oracle_salt_runtime_delta_percent":(ob/b-1)*100,"default_first_shuffle_max_median_ratio":br,"sampled_salt_first_shuffle_max_median_ratio":sr,"first_shuffle_imbalance_delta_percent":(sr/br-1)*100,"sampled_salt_faster":sb<b,"sampled_salt_reduced_first_shuffle_imbalance":sr<br,"interpretation":"Aggregation microbenchmark only; measured overhead is workload-specific and is not transferred as a join cost label."})
    return p5, out


def json_safe(value):
    if isinstance(value, dict): return {k: json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)): return [json_safe(v) for v in value]
    if isinstance(value, (float, np.floating)) and not math.isfinite(float(value)): return None
    if isinstance(value, (np.integer,)): return int(value)
    if isinstance(value, (np.floating,)): return float(value)
    return value


def main():
    p1=latest_run(P1_ROOT,"oracle_preexecution_cost_features.csv")
    oracle, oracle_cols=read_csv(p1/"oracle_preexecution_cost_features.csv")
    sampled, sampled_cols=read_csv(p1/"sampled_preexecution_cost_features.csv")
    for label, rows, cols in (("ORACLE",oracle,oracle_cols),("SAMPLED_15PCT_SEED42",sampled,sampled_cols)):
        req={"dataset","key","strategy","actual_median_seconds","estimated_shuffle_bytes_proxy","estimated_cpu_work_proxy","estimated_broadcast_replication_bytes","estimated_imbalance_proxy","estimated_frequency","estimated_frequency_share","dataset_rows","dataset_hhi","dataset_top1_share"}
        if req-set(cols): raise ValueError(f"{label} input missing columns: {sorted(req-set(cols))}")
        _, inference_names = feature_vector(rows[0])
        leaked = FORBIDDEN & set(inference_names)
        if leaked: raise RuntimeError(f"Post-execution leakage detected in inference vector: {sorted(leaked)}")
        grouped(rows)
    p5, p5_cal=load_package5_calibration()
    stamp=datetime.now(timezone.utc).strftime("run_%Y%m%d_%H%M%S")
    out=OUT_ROOT/stamp; n=1
    while out.exists(): out=OUT_ROOT/f"{stamp}_{n}"; n+=1
    out.mkdir(parents=True)

    all_metrics=[]; all_dec=[]; all_pred=[]; all_queries=[]; all_tuning=[]; all_baselines=[]
    for campaign, rows in (("ORACLE",oracle),("SAMPLED_15PCT_SEED42",sampled)):
        pr, dec, qd, tune, met=evaluate_campaign(rows,campaign)
        all_pred.extend(pr); all_dec.extend(dec); all_queries.extend(qd); all_tuning.extend(tune); all_metrics.append(met)
        all_baselines.extend(policy_baselines(rows,campaign))
    write_csv(out/"nested_lodo_predictions.csv",all_pred)
    write_csv(out/"nested_lodo_key_decisions.csv",all_dec)
    write_csv(out/"nested_lodo_query_decisions.csv",all_queries)
    write_csv(out/"nested_lodo_alpha_tuning_trace.csv",all_tuning)
    write_csv(out/"nested_lodo_metrics.csv",all_metrics)
    write_csv(out/"heldout_policy_baselines.csv",all_baselines)
    write_csv(out/"package5_aggregation_salt_calibration.csv",p5_cal)
    leakage=[{"input_feature":f,"allowed_as_preexecution_predictor":f not in FORBIDDEN,"reason":"Observed execution outcome; excluded from all feature vectors." if f in FORBIDDEN else "Declared pre-execution feature or derived only from it."} for f in sorted(set(oracle_cols)|set(sampled_cols))]
    write_csv(out/"feature_leakage_audit.csv",leakage)

    target_rows=[]
    for m in all_metrics:
        target_rows += [
            {"campaign":m["campaign"],"target":"MAPE <= 25%","observed":m["mape_percent"],"status":"PASS" if m["mape_percent"]<=25 else "NOT_MET"},
            {"campaign":m["campaign"],"target":"Spearman >= 0.80","observed":m["spearman"],"status":"PASS" if math.isfinite(m["spearman"]) and m["spearman"]>=0.8 else "NOT_MET"},
            {"campaign":m["campaign"],"target":"Per-key selector accuracy >= 80%","observed":m["selector_accuracy_percent"],"status":"PASS" if m["selector_accuracy_percent"]>=80 else "NOT_MET"},
            {"campaign":m["campaign"],"target":"At least 90% groups within 10% regret","observed":m["groups_within_10pct_regret_percent"],"status":"PASS" if m["groups_within_10pct_regret_percent"]>=90 else "NOT_MET"},
        ]
    write_csv(out/"evaluator_target_status.csv",target_rows)
    summary={"status":"PASS_ANALYSIS_COMPLETED","package":"Package 6 nested LODO selector validation","package1_input_run":str(p1),"package5_input_run":str(p5),"campaigns":2,"alpha_grid":list(ALPHAS),"outer_holdout":"leave-one-dataset-out","inner_tuning":"leave-one-training-dataset-out; uses outer-training datasets only","spark_launched":False,"post_execution_predictor_leakage":"NONE_BY_FEATURE_WHITELIST_AUDIT","metrics":all_metrics,"note":"No model or strategy is claimed to meet evaluator targets unless evaluator_target_status.csv says PASS. Package 5 aggregation timings remain a separate workload diagnostic."}
    (out/"package6_summary.json").write_text(json.dumps(json_safe(summary),indent=2,allow_nan=False)+"\n",encoding="utf-8")
    report=["BD-03 PACKAGE 6 — NESTED LODO SELECTOR VALIDATION",f"Generated UTC: {datetime.now(timezone.utc).isoformat()}",f"Package 1 input: {p1}",f"Package 5 input: {p5}","", "NESTED LODO RESULTS"]
    for m in all_metrics:
        report.append(f"{m['campaign']}: MAPE={m['mape_percent']:.3f}%; Spearman={m['spearman']:.4f}; per-key accuracy={m['selector_accuracy_percent']:.2f}%; mean regret={m['mean_regret_percent']:.3f}%; within-10%={m['groups_within_10pct_regret_percent']:.2f}%; per-query accuracy={m['per_query_accuracy_percent']:.2f}%")
    report += ["", "PACKAGE 5 AGGREGATION TRANSFER CHECK"]
    for r in p5_cal:
        report.append(f"{r['dataset']}: sampled salt runtime delta={r['sampled_salt_runtime_delta_percent']:.2f}%; first-shuffle max/median delta={r['first_shuffle_imbalance_delta_percent']:.2f}%")
    report += ["", "INTERPRETATION", "Nested LODO tunes Ridge alpha using only the outer-training datasets. It does not guarantee evaluator targets. Package 5 data is treated only as an aggregation-specific calibration audit, not mixed into the isolated-key join model.", "Selector metrics remain limited by the small dataset count (three synthetic Zipf datasets) and the existing isolated-key benchmark design."]
    (out/"package6_report.txt").write_text("\n".join(report)+"\n",encoding="utf-8")
    print("========== PACKAGE 6 COMPLETE ==========")
    print("Status: PASS_ANALYSIS_COMPLETED")
    print("Package 1 input:",p1)
    print("Package 5 input:",p5)
    print("Output:",out)
    print("Report:",out/"package6_report.txt")
    print("Targets:",out/"evaluator_target_status.csv")

if __name__=="__main__":
    try: main()
    except Exception as exc:
        print(f"PACKAGE 6 FAILED: {exc}",file=sys.stderr); raise
