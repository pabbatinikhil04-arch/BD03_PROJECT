#!/usr/bin/env python3
"""BD-03 offline observed cost-component ablation and evidence audit.

This program does NOT launch Spark. It joins the completed Oracle per-key
benchmark with its Spark event metrics, summarizes observed cost components,
performs exploratory leave-one-dataset-out explanatory regressions, and
compares Oracle/Sampled common-strategy medians descriptively.

Important: event metrics are post-execution measurements. The explanatory
ablation is NOT a deployable pre-execution selector and must not be described
as one. Broadcast replication bytes are not present in the currently supplied
event-metric schema; the report explicitly marks this ablation unavailable.
"""

from __future__ import annotations
import csv
import json
import math
import statistics
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

ROOT = Path.cwd()
ORACLE_RUNS = ROOT / "results/per_key_group_benchmark_v1/per_key_group_runs.csv"
ORACLE_SUMMARY = ROOT / "results/per_key_group_benchmark_v1/per_key_group_strategy_summary.csv"
ORACLE_EVENTS = ROOT / "results/per_key_group_benchmark_v1/event_extraction_v1/per_key_group_event_metrics.csv"
ORACLE_VALIDATION = ROOT / "results/per_key_group_benchmark_v1/per_key_group_validation.csv"
ORACLE_WINNERS = ROOT / "results/per_key_group_benchmark_v1/per_key_group_exhaustive_best.csv"
SAMPLED_RUNS = ROOT / "results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_runs.csv"
SAMPLED_SUMMARY = ROOT / "results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_summary.csv"
SAMPLED_VALIDATION = ROOT / "results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_validation.csv"
SAMPLED_WINNERS = ROOT / "results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_exhaustive_best.csv"

OUT_BASE = ROOT / "results/cost_term_ablation_v1"

COMMON_STRATEGIES = ("NO_CHANGE_SHUFFLE", "BROADCAST_JOIN", "SALTED_AGG_8")
STRATEGIES = COMMON_STRATEGIES + ("EXACT_FREQ_SPLIT_AGG",)
SAMPLED_SPLIT = "SAMPLED_ESTIMATE_SPLIT_AGG"


def read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    if not path.exists():
        raise FileNotFoundError(f"Required input not found: {path.relative_to(ROOT)}")
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            raise ValueError(f"CSV has no header: {path}")
        return list(reader.fieldnames), list(reader)


def write_csv(path: Path, rows: list[dict], columns: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if columns is None:
        columns = list(rows[0]) if rows else []
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def num(row: dict, field: str, default: float = 0.0) -> float:
    try:
        value = float(row.get(field, ""))
        return value if math.isfinite(value) else default
    except (TypeError, ValueError):
        return default


def median(values: Iterable[float]) -> float:
    vals = list(values)
    return float(statistics.median(vals)) if vals else 0.0


def q1(values: Iterable[float]) -> float:
    vals = sorted(values)
    if not vals:
        return 0.0
    if len(vals) == 1:
        return float(vals[0])
    return float(statistics.quantiles(vals, n=4, method="inclusive")[0])


def q3(values: Iterable[float]) -> float:
    vals = sorted(values)
    if not vals:
        return 0.0
    if len(vals) == 1:
        return float(vals[0])
    return float(statistics.quantiles(vals, n=4, method="inclusive")[2])


def average_ranks(values: list[float]) -> list[float]:
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i + 1
        while j < len(order) and values[order[j]] == values[order[i]]:
            j += 1
        rank = (i + 1 + j) / 2.0
        for k in range(i, j):
            ranks[order[k]] = rank
        i = j
    return ranks


def pearson(x: list[float], y: list[float]) -> float | None:
    if len(x) < 3:
        return None
    mx, my = statistics.mean(x), statistics.mean(y)
    dx, dy = [v - mx for v in x], [v - my for v in y]
    sx = math.sqrt(sum(v * v for v in dx))
    sy = math.sqrt(sum(v * v for v in dy))
    if sx == 0 or sy == 0:
        return None
    return sum(a * b for a, b in zip(dx, dy)) / (sx * sy)


def spearman(x: list[float], y: list[float]) -> float | None:
    if len(x) < 3:
        return None
    return pearson(average_ranks(x), average_ranks(y))


def ridge_fit_predict(train_x: list[list[float]], train_y: list[float], test_x: list[list[float]], alpha: float = 1.0) -> list[float]:
    """Small pure-Python ridge solver using Gaussian elimination."""
    if not train_x or not test_x:
        return []
    p = len(train_x[0])
    mu = [sum(row[j] for row in train_x) / len(train_x) for j in range(p)]
    sd = []
    for j in range(p):
        variance = sum((row[j] - mu[j]) ** 2 for row in train_x) / len(train_x)
        sd.append(math.sqrt(variance) or 1.0)

    z_train = [[(row[j] - mu[j]) / sd[j] for j in range(p)] for row in train_x]
    z_test = [[(row[j] - mu[j]) / sd[j] for j in range(p)] for row in test_x]
    design = [[1.0] + row for row in z_train]
    target_n = p + 1
    matrix = [[0.0] * target_n for _ in range(target_n)]
    vector = [0.0] * target_n
    for row, y in zip(design, train_y):
        for i in range(target_n):
            vector[i] += row[i] * y
            for j in range(target_n):
                matrix[i][j] += row[i] * row[j]
    for i in range(1, target_n):
        matrix[i][i] += alpha

    # Gaussian elimination with partial pivoting.
    for col in range(target_n):
        pivot = max(range(col, target_n), key=lambda r: abs(matrix[r][col]))
        if abs(matrix[pivot][col]) < 1e-12:
            raise ArithmeticError("Singular ridge system")
        matrix[col], matrix[pivot] = matrix[pivot], matrix[col]
        vector[col], vector[pivot] = vector[pivot], vector[col]
        scale = matrix[col][col]
        for j in range(col, target_n):
            matrix[col][j] /= scale
        vector[col] /= scale
        for r in range(target_n):
            if r == col:
                continue
            factor = matrix[r][col]
            if factor == 0:
                continue
            for j in range(col, target_n):
                matrix[r][j] -= factor * matrix[col][j]
            vector[r] -= factor * vector[col]

    beta = vector
    predictions = []
    for row in z_test:
        prediction = beta[0] + sum(beta[j + 1] * row[j] for j in range(p))
        predictions.append(max(prediction, 1e-9))
    return predictions


def metric_record(model_name: str, actual: list[float], predicted: list[float], folds: int) -> dict:
    if not actual:
        return {"model": model_name, "observations": 0, "lodo_mape_percent": "", "lodo_spearman": "", "folds": folds}
    mape = statistics.mean(abs(p - a) / a for a, p in zip(actual, predicted) if a > 0) * 100.0
    rho = spearman(actual, predicted)
    return {
        "model": model_name,
        "observations": len(actual),
        "lodo_mape_percent": round(mape, 6),
        "lodo_spearman": "" if rho is None else round(rho, 6),
        "folds": folds,
    }


def self_test() -> None:
    assert abs((spearman([1, 2, 3], [1, 2, 3]) or 0) - 1.0) < 1e-9
    assert abs((spearman([1, 2, 3], [3, 2, 1]) or 0) + 1.0) < 1e-9
    preds = ridge_fit_predict([[0.0], [1.0], [2.0], [3.0]], [1.0, 3.0, 5.0, 7.0], [[4.0]], alpha=0.0001)
    assert len(preds) == 1 and abs(preds[0] - 9.0) < 0.1, preds
    print("SELF-TEST PASS: ranks, ridge fit/predict, and numerical guards")


def main() -> int:
    self_test()
    required = [ORACLE_RUNS, ORACLE_SUMMARY, ORACLE_EVENTS, ORACLE_VALIDATION, ORACLE_WINNERS,
                SAMPLED_RUNS, SAMPLED_SUMMARY, SAMPLED_VALIDATION, SAMPLED_WINNERS]
    for path in required:
        if not path.exists():
            raise FileNotFoundError(f"Missing required artifact: {path.relative_to(ROOT)}")

    run_cols, oracle_runs = read_csv(ORACLE_RUNS)
    _, oracle_summaries = read_csv(ORACLE_SUMMARY)
    _, oracle_events = read_csv(ORACLE_EVENTS)
    _, oracle_validations = read_csv(ORACLE_VALIDATION)
    _, oracle_winners = read_csv(ORACLE_WINNERS)
    _, sampled_runs = read_csv(SAMPLED_RUNS)
    _, sampled_summaries = read_csv(SAMPLED_SUMMARY)
    _, sampled_validations = read_csv(SAMPLED_VALIDATION)
    _, sampled_winners = read_csv(SAMPLED_WINNERS)

    # Filter measured runs; the event file contains warm-ups too.
    measured_runs = [r for r in oracle_runs if r.get("run_type") == "MEASURED"]
    if len(measured_runs) != 520:
        raise ValueError(f"Expected 520 Oracle measured runs, found {len(measured_runs)}")
    if len(oracle_events) != 624:
        raise ValueError(f"Expected 624 Oracle event rows, found {len(oracle_events)}")
    if len(oracle_summaries) != 104 or len(sampled_summaries) != 104:
        raise ValueError("Expected 104 Oracle and 104 sampled strategy summaries")
    if len(oracle_validations) != 104 or len(sampled_validations) != 104:
        raise ValueError("Expected 104 validation rows in each campaign")
    if any(int(num(r, "correctness_mismatches")) != 0 for r in oracle_validations + sampled_validations):
        raise ValueError("Nonzero correctness mismatch found in validation CSVs")
    if any(r.get("validation_status") != "PASS" for r in oracle_validations + sampled_validations):
        raise ValueError("Validation status is not PASS in one or both campaigns")

    run_by_id = {r["job_group_id"]: r for r in measured_runs}
    event_by_id = {r["job_group_id"]: r for r in oracle_events}
    if len(run_by_id) != 520:
        raise ValueError("Oracle measured job group IDs are not unique")
    missing_event_ids = sorted(set(run_by_id) - set(event_by_id))
    if missing_event_ids:
        raise ValueError(f"Missing event metrics for {len(missing_event_ids)} measured runs")

    # Merge measured raw runtime with event metrics on exact Spark job-group ID.
    merged_runs = []
    for gid, run in run_by_id.items():
        e = event_by_id[gid]
        row = {k: run.get(k, "") for k in ("dataset", "key", "strategy", "run_number", "job_group_id")}
        row["elapsed_seconds"] = num(run, "elapsed_seconds")
        for field in [
            "stage_count", "successful_task_count", "median_task_duration_ms", "max_task_duration_ms",
            "max_stage_max_median_ratio", "executor_run_time_ms", "executor_cpu_time_ns", "jvm_gc_time_ms",
            "shuffle_read_bytes", "shuffle_write_bytes", "shuffle_records_read", "shuffle_records_written",
            "memory_bytes_spilled", "disk_bytes_spilled", "max_peak_execution_memory_bytes", "input_bytes", "output_bytes",
        ]:
            row[field] = num(e, field)
        row["total_shuffle_bytes"] = row["shuffle_read_bytes"] + row["shuffle_write_bytes"]
        row["total_spill_bytes"] = row["memory_bytes_spilled"] + row["disk_bytes_spilled"]
        merged_runs.append(row)

    # Aggregate event metrics by key-strategy using medians across measured runs.
    groups = defaultdict(list)
    for row in merged_runs:
        groups[(row["dataset"], row["key"], row["strategy"])].append(row)

    summary_lookup = {(r["dataset"], r["key"], r["strategy"]): r for r in oracle_summaries}
    profile_rows = []
    for key, items in sorted(groups.items()):
        if len(items) != 5:
            raise ValueError(f"Expected five measured runs for {key}, found {len(items)}")
        ds, k, strategy = key
        s = summary_lookup.get(key)
        if s is None:
            raise ValueError(f"Missing strategy summary for {key}")
        out = {"dataset": ds, "key": k, "strategy": strategy,
               "exact_frequency": num(s, "exact_frequency"),
               "frequency_share": num(s, "frequency_share"),
               "median_elapsed_seconds": num(s, "median_seconds"),
               "q1_elapsed_seconds": num(s, "q1_seconds"),
               "q3_elapsed_seconds": num(s, "q3_seconds"),
               "measured_runs": len(items)}
        metrics = [
            "stage_count", "successful_task_count", "median_task_duration_ms", "max_task_duration_ms",
            "max_stage_max_median_ratio", "executor_run_time_ms", "executor_cpu_time_ns", "jvm_gc_time_ms",
            "shuffle_read_bytes", "shuffle_write_bytes", "shuffle_records_read", "shuffle_records_written",
            "memory_bytes_spilled", "disk_bytes_spilled", "max_peak_execution_memory_bytes", "input_bytes", "output_bytes",
            "total_shuffle_bytes", "total_spill_bytes",
        ]
        for field in metrics:
            out[f"median_{field}"] = median(r[field] for r in items)
        out["broadcast_plan_flag"] = 1 if strategy == "BROADCAST_JOIN" else 0
        out["replication_bytes_measurement"] = "NOT_AVAILABLE_IN_EVENT_SCHEMA"
        profile_rows.append(out)

    # Component/runtimes association across 104 observations. These are
    # post-execution diagnostics, NOT pre-execution selector features.
    corr_fields = [
        "median_total_shuffle_bytes", "median_executor_cpu_time_ns",
        "median_max_stage_max_median_ratio", "median_total_spill_bytes",
        "median_jvm_gc_time_ms", "median_max_peak_execution_memory_bytes",
        "broadcast_plan_flag",
    ]
    targets = [math.log(max(r["median_elapsed_seconds"], 1e-9)) for r in profile_rows]
    association_rows = []
    for field in corr_fields:
        xs = [math.log1p(max(r[field], 0.0)) for r in profile_rows]
        pr = pearson(xs, targets)
        sr = spearman(xs, targets)
        association_rows.append({"component": field, "pearson_with_log_runtime": "" if pr is None else round(pr, 6),
                                 "spearman_with_log_runtime": "" if sr is None else round(sr, 6),
                                 "observations": len(profile_rows),
                                 "interpretation": "post-execution association; not causal and not a pre-execution feature"})

    # Exploratory observed-component ablation using leave-one-dataset-out.
    # Each row is a dataset/key/strategy profile. Feature columns below are
    # post-execution metrics, deliberately labeled explanatory only.
    component_sets = {
        "FULL_OBSERVED_COMPONENTS": corr_fields[:-1],
        "NO_SHUFFLE": [x for x in corr_fields[:-1] if x != "median_total_shuffle_bytes"],
        "NO_CPU": [x for x in corr_fields[:-1] if x != "median_executor_cpu_time_ns"],
        "NO_IMBALANCE": [x for x in corr_fields[:-1] if x != "median_max_stage_max_median_ratio"],
        "NO_SPILL": [x for x in corr_fields[:-1] if x != "median_total_spill_bytes"],
        "NO_GC": [x for x in corr_fields[:-1] if x != "median_jvm_gc_time_ms"],
        "NO_PEAK_MEMORY": [x for x in corr_fields[:-1] if x != "median_max_peak_execution_memory_bytes"],
    }
    prediction_rows = []
    ablation_summary = []
    datasets = sorted({r["dataset"] for r in profile_rows})
    for model_name, fields in component_sets.items():
        all_actual, all_pred = [], []
        for heldout in datasets:
            train = [r for r in profile_rows if r["dataset"] != heldout]
            test = [r for r in profile_rows if r["dataset"] == heldout]
            x_train = [[math.log1p(max(r[f], 0.0)) for f in fields] for r in train]
            y_train = [math.log(max(r["median_elapsed_seconds"], 1e-9)) for r in train]
            x_test = [[math.log1p(max(r[f], 0.0)) for f in fields] for r in test]
            # Model predicts log(runtime); convert prediction back to seconds.
            pred_log = ridge_fit_predict(x_train, y_train, x_test, alpha=2.0)
            for r, lp in zip(test, pred_log):
                pred_sec = math.exp(lp)
                actual = r["median_elapsed_seconds"]
                all_actual.append(actual)
                all_pred.append(pred_sec)
                prediction_rows.append({"model": model_name, "held_out_dataset": heldout,
                    "dataset": r["dataset"], "key": r["key"], "strategy": r["strategy"],
                    "actual_median_seconds": actual, "predicted_seconds": pred_sec,
                    "absolute_percentage_error": abs(pred_sec - actual) / actual * 100.0,
                    "predictors": ";".join(fields),
                    "predictor_scope": "observed post-execution component diagnostics only"})
        metric = metric_record(model_name, all_actual, all_pred, len(datasets))
        metric["terms_retained"] = ";".join(fields)
        metric["model_scope"] = "exploratory post-execution explanatory ablation; not a pre-execution selector"
        ablation_summary.append(metric)

    # Direct comparison of common strategy medians for same dataset/key.
    sampled_lookup = {(r["dataset"], r["key"], r["strategy"]): r for r in sampled_summaries}
    oracle_lookup = {(r["dataset"], r["key"], r["strategy"]): r for r in oracle_summaries}
    common_rows = []
    for ds, key, strategy in sorted(oracle_lookup):
        if strategy not in COMMON_STRATEGIES:
            continue
        sr = sampled_lookup.get((ds, key, strategy))
        if sr is None:
            continue
        o = oracle_lookup[(ds, key, strategy)]
        oracle_t = num(o, "median_seconds")
        sampled_t = num(sr, "median_seconds")
        common_rows.append({"dataset": ds, "key": key, "strategy": strategy,
            "oracle_median_seconds": oracle_t, "sampled_median_seconds": sampled_t,
            "sampled_minus_oracle_seconds": sampled_t - oracle_t,
            "sampled_to_oracle_ratio": sampled_t / oracle_t if oracle_t else "",
            "interpretation": "descriptive only: campaigns were run separately"})

    # Winner agreement among common 3 strategies only.
    oracle_common_winners = {}
    for ds in sorted({r["dataset"] for r in oracle_summaries}):
        keys = sorted({r["key"] for r in oracle_summaries if r["dataset"] == ds})
        for key in keys:
            o = [r for r in oracle_summaries if r["dataset"] == ds and r["key"] == key and r["strategy"] in COMMON_STRATEGIES]
            s = [r for r in sampled_summaries if r["dataset"] == ds and r["key"] == key and r["strategy"] in COMMON_STRATEGIES]
            if len(o) != 3 or len(s) != 3:
                continue
            ow = min(o, key=lambda r: num(r, "median_seconds"))["strategy"]
            sw = min(s, key=lambda r: num(r, "median_seconds"))["strategy"]
            oracle_common_winners[(ds, key)] = ow
            sampled_common = [r for r in s if r["strategy"] == sw][0]
            oracle_selected = [r for r in o if r["strategy"] == sw][0]
            oracle_best = min(num(r, "median_seconds") for r in o)
            sampled_common_t = num(sampled_common, "median_seconds")
            oracle_selected_t = num(oracle_selected, "median_seconds")
            common_rows.append({"dataset": ds, "key": key, "strategy": "COMMON_THREE_WINNER_DECISION",
                "oracle_median_seconds": oracle_best,
                "sampled_median_seconds": sampled_common_t,
                "sampled_minus_oracle_seconds": "",
                "sampled_to_oracle_ratio": "",
                "interpretation": f"oracle_best={ow}; sampled_best={sw}; regret_on_oracle={((oracle_selected_t / oracle_best) - 1) * 100:.4f}%"})

    # Strict evidence status and report.
    replication_available = any("broadcast_bytes" in c.lower() or "replication_bytes" in c.lower() for c in (read_csv(ORACLE_EVENTS)[0]))
    report_lines = [
        "BD-03 COST-TERM ABLATION AND EVIDENCE REPORT",
        f"Generated UTC: {datetime.now(timezone.utc).isoformat()}",
        f"Project root: {ROOT}",
        "",
        "INPUT VALIDATION",
        f"Oracle measured run rows: {len(measured_runs)} (expected 520)",
        f"Oracle event rows: {len(oracle_events)} (expected 624)",
        f"Oracle strategy profiles: {len(profile_rows)} (expected 104)",
        f"Sampled strategy summaries: {len(sampled_summaries)} (expected 104)",
        f"Missing measured event IDs: {len(missing_event_ids)}",
        f"Oracle/sample validations passed: {sum(r.get('validation_status') == 'PASS' for r in oracle_validations + sampled_validations)}/{len(oracle_validations + sampled_validations)}",
        "",
        "OBSERVED COMPONENT ABLATION (EXPLANATORY ONLY)",
        "These LODO regressions use post-execution Spark metrics. They are NOT valid pre-execution selector models.",
    ]
    for m in ablation_summary:
        report_lines.append(f"{m['model']}: MAPE={m['lodo_mape_percent']}%; Spearman={m['lodo_spearman']}; observations={m['observations']}; folds={m['folds']}")
    report_lines += [
        "",
        "REPLICATION COMPONENT",
        ("A replication-bytes column was found in the event schema." if replication_available else
         "NOT MEASURED: current event schema has no broadcast replication bytes. Do not treat a broadcast plan flag as replication volume."),
        "A proper replication ablation requires capturing BroadcastExchange data size/bytes or calculating a documented pre-execution broadcast-size estimate.",
        "",
        "COST COMPONENT ASSOCIATIONS",
    ]
    for a in association_rows:
        report_lines.append(f"{a['component']}: Pearson={a['pearson_with_log_runtime']}; Spearman={a['spearman_with_log_runtime']}")
    report_lines += [
        "",
        "CAMPAIGN COMPARISON LIMITATION",
        "Oracle and sampled campaigns were run separately. Timing deltas are descriptive, not causal speedups.",
        "Exact-frequency split and sampled-estimate split remain different algorithms and are not pooled.",
        "",
        "EVALUATOR STATUS",
        "PASS: input integrity, event-to-run matching, and observed-component ablation outputs generated.",
        "PARTIAL: replication-byte ablation remains unavailable; JOB multiway workloads, paper-faithful BPAG-R validation, pre-execution cost-term ablation, Catalyst selector integration, larger scales and multi-node evidence remain separate requirements.",
        "",
        "FINAL STATUS: PASS_WITH_REMAINING_REQUIREMENTS",
    ]

    run_stamp = datetime.now(timezone.utc).strftime("run_%Y%m%d_%H%M%S")
    out_dir = OUT_BASE / run_stamp
    out_dir.mkdir(parents=True, exist_ok=False)
    write_csv(out_dir / "oracle_measured_runs_with_event_metrics.csv", merged_runs)
    write_csv(out_dir / "oracle_cost_component_profiles.csv", profile_rows)
    write_csv(out_dir / "observed_component_runtime_associations.csv", association_rows)
    write_csv(out_dir / "observed_component_ablation_lodo.csv", prediction_rows)
    write_csv(out_dir / "observed_component_ablation_summary.csv", ablation_summary)
    write_csv(out_dir / "oracle_sampled_common_strategy_timing.csv", common_rows)
    (out_dir / "cost_term_ablation_report.txt").write_text("\n".join(report_lines) + "\n", encoding="utf-8")
    manifest = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "project_root": str(ROOT),
        "output_dir": str(out_dir),
        "oracle_measured_runs": len(measured_runs),
        "oracle_event_rows": len(oracle_events),
        "oracle_profiles": len(profile_rows),
        "sampled_profiles": len(sampled_summaries),
        "ablation_models": len(ablation_summary),
        "replication_bytes_available": replication_available,
        "status": "PASS_WITH_REMAINING_REQUIREMENTS",
        "important_scope": "observed post-execution explanatory ablation; not pre-execution selector evaluation",
    }
    (out_dir / "cost_term_ablation_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    (OUT_BASE / "latest_run.txt").write_text(str(out_dir.relative_to(ROOT)) + "\n", encoding="utf-8")

    print("\n========== BD-03 COST TERM ABLATION COMPLETE ==========")
    print("Oracle measured runs:", len(measured_runs))
    print("Oracle event rows:", len(oracle_events))
    print("Per-key strategy profiles:", len(profile_rows))
    print("Ablation models:", len(ablation_summary))
    print("Replication bytes available:", replication_available)
    print("Output:", out_dir)
    print("PASS: input validation and ablation artifacts generated.")
    print("NOTE: observed component models are explanatory; they are not pre-execution selector models.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
