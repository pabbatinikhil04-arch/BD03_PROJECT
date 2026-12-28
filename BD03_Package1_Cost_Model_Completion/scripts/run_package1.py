#!/usr/bin/env python3
"""BD-03 Package 1: pre-execution cost model, selector, and ablation.

Uses existing benchmark outputs only. Does not launch Spark or change source data.
Observed Spark metrics are retained for diagnostics, never used as inference features.
"""
from __future__ import annotations

import csv
import json
import math
import os
import statistics
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

try:
    import numpy as np
except ImportError as exc:
    raise SystemExit(
        "NumPy is required. Your project environment previously showed NumPy 1.21.5. "
        "Activate that same Python environment or install numpy>=1.21."
    ) from exc

ROOT = Path.cwd()

INPUTS = {
    "oracle_summary": ROOT / "results/per_key_group_benchmark_v1/per_key_group_strategy_summary.csv",
    "oracle_validation": ROOT / "results/per_key_group_benchmark_v1/per_key_group_validation.csv",
    "oracle_events": ROOT / "results/per_key_group_benchmark_v1/event_extraction_v1/per_key_group_event_metrics.csv",
    "sampled_summary": ROOT / "results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_summary.csv",
    "sampled_validation": ROOT / "results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_validation.csv",
    "sampled_coverage": ROOT / "results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_oracle_coverage.csv",
    "skew_statistics": ROOT / "results/skew_statistics.csv",
}

PARTITIONS = int(os.environ.get("BD03_PARTITIONS", "10"))
SALT_BUCKETS = int(os.environ.get("BD03_SALT_BUCKETS", "8"))
REPLICATION_COPIES = int(os.environ.get("BD03_REPLICATION_COPIES", "1"))
RIDGE_ALPHA = float(os.environ.get("BD03_PACKAGE1_RIDGE_ALPHA", "1.0"))

STRATEGY_MAP_ORACLE = {
    "NO_CHANGE_SHUFFLE": "NO_CHANGE",
    "BROADCAST_JOIN": "BROADCAST",
    "SALTED_AGG_8": "SALTING",
    "EXACT_FREQ_SPLIT_AGG": "SPLIT",
}
STRATEGY_MAP_SAMPLED = {
    "NO_CHANGE_SHUFFLE": "NO_CHANGE",
    "BROADCAST_JOIN": "BROADCAST",
    "SALTED_AGG_8": "SALTING",
    "SAMPLED_ESTIMATE_SPLIT_AGG": "SPLIT",
}
STRATEGIES = ["NO_CHANGE", "BROADCAST", "SALTING", "SPLIT"]
COMPONENTS = ["shuffle", "cpu", "replication", "imbalance"]


def read_csv(path: Path):
    if not path.exists():
        raise FileNotFoundError(f"Required input missing: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            raise ValueError(f"CSV header missing: {path}")
        return list(reader), list(reader.fieldnames)


def write_csv(path: Path, rows, columns=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if columns is None:
        columns = list(rows[0].keys()) if rows else []
    if not columns:
        raise ValueError(f"Cannot write empty CSV without columns: {path}")
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def num(v, label, default=None):
    try:
        x = float(v)
        if not math.isfinite(x):
            raise ValueError
        return x
    except (TypeError, ValueError):
        if default is not None:
            return float(default)
        raise ValueError(f"Invalid numeric value {label}={v!r}")


def dataset_bytes(path: Path) -> int:
    if not path.exists():
        raise FileNotFoundError(f"Dataset path missing: {path}")
    if path.is_file():
        return path.stat().st_size
    total = 0
    for p in path.rglob("*"):
        if p.is_file() and not p.name.startswith("."):
            total += p.stat().st_size
    if total <= 0:
        raise ValueError(f"No data bytes found under {path}")
    return total


def quantile(values, q):
    vals = sorted(float(x) for x in values)
    if not vals:
        return 0.0
    if len(vals) == 1:
        return vals[0]
    pos = (len(vals) - 1) * q
    lo, hi = math.floor(pos), math.ceil(pos)
    if lo == hi:
        return vals[lo]
    return vals[lo] * (hi - pos) + vals[hi] * (pos - lo)


def average_ranks(values):
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i + 1
        while j < len(order) and values[order[j]] == values[order[i]]:
            j += 1
        # One-based average rank for tied values.
        rank = ((i + 1) + j) / 2.0
        for k in range(i, j):
            ranks[order[k]] = rank
        i = j
    return ranks


def spearman(a, b):
    if len(a) < 2:
        return float("nan")
    ra = np.asarray(average_ranks(list(a)), dtype=float)
    rb = np.asarray(average_ranks(list(b)), dtype=float)
    if np.std(ra) == 0 or np.std(rb) == 0:
        return float("nan")
    return float(np.corrcoef(ra, rb)[0, 1])


def ridge_fit(x, y, alpha=RIDGE_ALPHA):
    x = np.asarray(x, dtype=float)
    y = np.asarray(y, dtype=float)
    if x.ndim != 2 or len(x) != len(y) or len(y) < 4:
        raise ValueError("Insufficient or invalid training matrix")
    mu = x.mean(axis=0)
    sd = x.std(axis=0)
    sd[sd < 1e-12] = 1.0
    z = (x - mu) / sd
    design = np.column_stack([np.ones(len(z)), z])
    penalty = np.eye(design.shape[1]) * float(alpha)
    penalty[0, 0] = 0.0
    beta = np.linalg.solve(design.T @ design + penalty, design.T @ y)
    return mu, sd, beta


def ridge_predict(model, x):
    mu, sd, beta = model
    x = np.asarray(x, dtype=float)
    z = (x - mu) / sd
    design = np.column_stack([np.ones(len(z)), z])
    # Response is log runtime.
    return np.exp(np.clip(design @ beta, -20, 20))


def median(values):
    return float(statistics.median([float(x) for x in values]))


def load_skew():
    rows, cols = read_csv(INPUTS["skew_statistics"])
    required = ["dataset", "non_null_rows", "distinct_keys", "max_frequency", "mean_frequency", "hhi", "top1_share"]
    missing = [c for c in required if c not in cols]
    if missing:
        raise ValueError(f"skew_statistics.csv missing columns: {missing}")
    result = {}
    for r in rows:
        d = r["dataset"].strip()
        result[d] = {
            "rows": num(r["non_null_rows"], f"{d}.rows"),
            "distinct": num(r["distinct_keys"], f"{d}.distinct"),
            "max_frequency": num(r["max_frequency"], f"{d}.max_frequency"),
            "mean_frequency": num(r["mean_frequency"], f"{d}.mean_frequency"),
            "hhi": num(r["hhi"], f"{d}.hhi"),
            "top1_share": num(r["top1_share"], f"{d}.top1_share"),
        }
    return result


def load_summary(path, mapping, frequency_field, is_sampled=False):
    rows, cols = read_csv(path)
    required = {"dataset", "key", "strategy", "measured_runs", "median_seconds", "all_runs_correct", frequency_field}
    missing = required - set(cols)
    if missing:
        raise ValueError(f"{path.name} missing columns: {sorted(missing)}")
    result = {}
    for r in rows:
        raw = r["strategy"].strip()
        if raw not in mapping:
            raise ValueError(f"Unexpected strategy {raw!r} in {path}")
        key = (r["dataset"].strip(), str(r["key"]).strip())
        if key + (mapping[raw],) in result:
            raise ValueError(f"Duplicate summary: {key}, {raw}")
        runs = int(num(r["measured_runs"], "measured_runs"))
        elapsed = num(r["median_seconds"], "median_seconds")
        if runs != 5 or elapsed <= 0:
            raise ValueError(f"Invalid run count/runtime for {key}, {raw}: {runs}, {elapsed}")
        if str(r["all_runs_correct"]).strip().lower() not in ("true", "1", "yes"):
            raise ValueError(f"Correctness flag not true for {key}, {raw}")
        freq = num(r[frequency_field], frequency_field)
        if freq <= 0:
            raise ValueError(f"Non-positive frequency for {key}, {raw}")
        result[key + (mapping[raw],)] = {
            "dataset": key[0], "key": key[1], "strategy": mapping[raw],
            "raw_strategy": raw, "median_seconds": elapsed,
            "measured_runs": runs, "estimated_frequency": freq,
            "frequency_source": "sampled_estimated_frequency" if is_sampled else "oracle_exact_frequency",
        }
    return result


def load_event_profiles():
    rows, cols = read_csv(INPUTS["oracle_events"])
    required = {
        "dataset", "key", "strategy", "run_type", "job_group_id",
        "shuffle_read_bytes", "shuffle_write_bytes", "executor_cpu_time_ns",
        "executor_run_time_ms", "max_stage_max_median_ratio", "memory_bytes_spilled",
        "disk_bytes_spilled", "jvm_gc_time_ms", "max_peak_execution_memory_bytes",
    }
    missing = required - set(cols)
    if missing:
        raise ValueError(f"Oracle event metrics missing columns: {sorted(missing)}")
    grouped = defaultdict(list)
    raw_to_normal = {
        "NO_CHANGE_SHUFFLE": "NO_CHANGE",
        "BROADCAST_JOIN": "BROADCAST",
        "SALTED_AGG_8": "SALTING",
        "EXACT_FREQ_SPLIT_AGG": "SPLIT",
    }
    for r in rows:
        if r["run_type"].strip().upper() != "MEASURED":
            continue
        raw = r["strategy"].strip()
        if raw not in raw_to_normal:
            continue
        k = (r["dataset"].strip(), str(r["key"]).strip(), raw_to_normal[raw])
        grouped[k].append(r)
    result = {}
    for k, rs in grouped.items():
        if len(rs) != 5:
            raise ValueError(f"Expected five measured event rows for {k}, found {len(rs)}")
        fields = [
            "shuffle_read_bytes", "shuffle_write_bytes", "executor_cpu_time_ns",
            "executor_run_time_ms", "max_stage_max_median_ratio", "memory_bytes_spilled",
            "disk_bytes_spilled", "jvm_gc_time_ms", "max_peak_execution_memory_bytes",
        ]
        result[k] = {f: median([num(r[f], f) for r in rs]) for f in fields}
        result[k]["measured_event_rows"] = len(rs)
    return result


def load_coverage(path):
    rows, cols = read_csv(path)
    required = {"dataset", "precision", "recall", "f1", "selection_basis"}
    missing = required - set(cols)
    if missing:
        raise ValueError(f"Sampled coverage file missing columns: {sorted(missing)}")
    if len(rows) != 3:
        raise ValueError(f"Expected coverage for three Zipf datasets, found {len(rows)}")
    for r in rows:
        for field in ("precision", "recall", "f1"):
            value = num(r[field], field)
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"Invalid {field} for {r['dataset']}: {value}")
    return rows


def load_validation(path):
    rows, cols = read_csv(path)
    if "correctness_mismatches" not in cols or "validation_status" not in cols:
        raise ValueError(f"Validation file missing correctness columns: {path}")
    failed = [r for r in rows if int(num(r["correctness_mismatches"], "mismatches")) != 0 or r["validation_status"].upper() != "PASS"]
    if failed:
        raise ValueError(f"Validation failures in {path.name}: {len(failed)}")
    return len(rows)


def file_size_features(skew):
    data_root = ROOT / "data/dataset"
    result = {}
    customer_bytes = dataset_bytes(data_root / "tpcds-sf1/customer.parquet")
    for dataset, st in skew.items():
        fact_bytes = dataset_bytes(data_root / dataset / "store_sales.parquet")
        row_width = fact_bytes / st["rows"]
        result[dataset] = {
            "fact_parquet_bytes": fact_bytes,
            "customer_parquet_bytes": customer_bytes,
            "estimated_fact_row_width_bytes": row_width,
        }
    return result


def build_features(summary, skew, sizes, campaign):
    output = []
    for (dataset, key, strategy), obs in sorted(summary.items()):
        st = skew[dataset]
        sz = sizes[dataset]
        freq = obs["estimated_frequency"]
        rows = st["rows"]
        share = freq / rows
        target = rows / PARTITIONS
        key_bytes = freq * sz["estimated_fact_row_width_bytes"]
        split_count = max(1, min(PARTITIONS, int(math.ceil(freq / max(target, 1.0)))))
        if strategy == "NO_CHANGE":
            shuffle_factor, cpu_factor, partition_factor = 2.0, 1.0, 1.0
        elif strategy == "BROADCAST":
            shuffle_factor, cpu_factor, partition_factor = 1.0, 1.05, 1.0
        elif strategy == "SALTING":
            shuffle_factor, cpu_factor, partition_factor = 2.5, 1.20, float(SALT_BUCKETS)
        else:
            shuffle_factor, cpu_factor, partition_factor = 3.0, 1.35, float(split_count)

        # Explicit pre-execution proxies. Multipliers are declared workload-plan
        # assumptions, not measured shuffle/CPU outcomes.
        shuffle_proxy = key_bytes * shuffle_factor
        cpu_proxy = freq * cpu_factor
        replication_proxy = (sz["customer_parquet_bytes"] * REPLICATION_COPIES) if strategy == "BROADCAST" else 0.0
        imbalance_proxy = (freq / max(target, 1.0)) / max(partition_factor, 1.0)

        row = {
            "campaign": campaign, "dataset": dataset, "key": key,
            "strategy": strategy, "raw_strategy": obs["raw_strategy"],
            "estimated_frequency": freq, "estimated_frequency_share": share,
            "dataset_rows": rows, "distinct_keys": st["distinct"],
            "dataset_hhi": st["hhi"], "dataset_top1_share": st["top1_share"],
            "dataset_max_to_mean_skew": st["max_frequency"] / max(st["mean_frequency"], 1.0),
            "estimated_fact_parquet_bytes": sz["fact_parquet_bytes"],
            "estimated_dimension_parquet_bytes": sz["customer_parquet_bytes"],
            "estimated_fact_row_width_bytes": sz["estimated_fact_row_width_bytes"],
            "estimated_key_input_bytes": key_bytes,
            "estimated_shuffle_bytes_proxy": shuffle_proxy,
            "estimated_cpu_work_proxy": cpu_proxy,
            "estimated_broadcast_replication_bytes": replication_proxy,
            "estimated_imbalance_proxy": imbalance_proxy,
            "estimated_split_count": split_count,
            "target_rows_per_partition": target,
            "partitions": PARTITIONS, "salt_buckets": SALT_BUCKETS,
            "replication_copies_assumption": REPLICATION_COPIES,
            "actual_median_seconds": obs["median_seconds"],
            "measured_runs": obs["measured_runs"],
            "frequency_source": obs["frequency_source"],
        }
        output.append(row)
    return output


def feature_vector(row, omitted=frozenset()):
    # All inferential variables below are pre-execution only.
    vals = []
    names = []
    component_fields = {
        "shuffle": ("log_shuffle_proxy", math.log1p(row["estimated_shuffle_bytes_proxy"])),
        "cpu": ("log_cpu_proxy", math.log1p(row["estimated_cpu_work_proxy"])),
        "replication": ("log_replication_proxy", math.log1p(row["estimated_broadcast_replication_bytes"])),
        "imbalance": ("log_imbalance_proxy", math.log1p(row["estimated_imbalance_proxy"])),
    }
    for component in COMPONENTS:
        if component not in omitted:
            name, value = component_fields[component]
            names.append(name)
            vals.append(value)
    always = [
        ("log_frequency", math.log1p(row["estimated_frequency"])),
        ("frequency_share", row["estimated_frequency_share"]),
        ("log_dataset_rows", math.log1p(row["dataset_rows"])),
        ("log_hhi", math.log1p(row["dataset_hhi"] * 1e6)),
        ("dataset_top1_share", row["dataset_top1_share"]),
    ]
    for name, value in always:
        names.append(name)
        vals.append(value)
    for s in ("BROADCAST", "SALTING", "SPLIT"):
        names.append(f"strategy_{s.lower()}")
        vals.append(1.0 if row["strategy"] == s else 0.0)
    return vals, names


def evaluate_lodo(rows, omitted=frozenset()):
    datasets = sorted({r["dataset"] for r in rows})
    predictions = []
    decisions = []
    for heldout in datasets:
        train = [r for r in rows if r["dataset"] != heldout]
        test = [r for r in rows if r["dataset"] == heldout]
        if len({r["dataset"] for r in train}) < 2:
            raise ValueError("LODO needs at least two training datasets")
        x_train = [feature_vector(r, omitted)[0] for r in train]
        y_train = [math.log(r["actual_median_seconds"]) for r in train]
        x_test = [feature_vector(r, omitted)[0] for r in test]
        model = ridge_fit(x_train, y_train)
        pred = ridge_predict(model, x_test)
        for r, p in zip(test, pred):
            predictions.append({
                "campaign": r["campaign"], "held_out_dataset": heldout,
                "dataset": r["dataset"], "key": r["key"],
                "strategy": r["strategy"],
                "actual_median_seconds": r["actual_median_seconds"],
                "predicted_seconds_lodo": float(p),
                "absolute_percentage_error": abs(float(p) - r["actual_median_seconds"]) / r["actual_median_seconds"] * 100.0,
            })
        by_key = defaultdict(list)
        for r in predictions:
            if r["held_out_dataset"] == heldout:
                by_key[r["dataset"], r["key"]].append(r)
        actual_lookup = {(r["dataset"], r["key"], r["strategy"]): r["actual_median_seconds"] for r in test}
        for (ds, key), group in sorted(by_key.items()):
            if len(group) != 4:
                continue
            chosen = min(group, key=lambda x: x["predicted_seconds_lodo"])
            best_strategy = min(STRATEGIES, key=lambda s: actual_lookup[(ds, key, s)])
            chosen_actual = actual_lookup[(ds, key, chosen["strategy"])]
            best_actual = actual_lookup[(ds, key, best_strategy)]
            decisions.append({
                "campaign": group[0]["campaign"], "held_out_dataset": heldout,
                "dataset": ds, "key": key,
                "predicted_strategy": chosen["strategy"],
                "exhaustive_best_strategy": best_strategy,
                "choice_correct": chosen["strategy"] == best_strategy,
                "chosen_actual_seconds": chosen_actual,
                "best_actual_seconds": best_actual,
                "regret_percent": (chosen_actual / best_actual - 1.0) * 100.0,
                "predicted_cost_margin_seconds": max(
                    0.0,
                    sorted(x["predicted_seconds_lodo"] for x in group)[1]
                    - min(x["predicted_seconds_lodo"] for x in group)
                ),
            })
    actual = [r["actual_median_seconds"] for r in predictions]
    predicted = [r["predicted_seconds_lodo"] for r in predictions]
    mape = float(np.mean([abs(p-a)/a for a, p in zip(actual, predicted)]) * 100.0)
    rho = spearman(actual, predicted)
    accuracy = 100.0 * sum(bool(r["choice_correct"]) for r in decisions) / max(1, len(decisions))
    regrets = [r["regret_percent"] for r in decisions]
    metrics = {
        "lodo_mape_percent": mape,
        "lodo_spearman": rho,
        "selector_accuracy_percent": accuracy,
        "mean_regret_percent": float(np.mean(regrets)) if regrets else float("nan"),
        "groups_within_10pct_regret_percent": 100.0 * sum(x <= 10 for x in regrets) / max(1, len(regrets)),
        "prediction_rows": len(predictions),
        "key_group_decisions": len(decisions),
        "folds": len(datasets),
    }
    return predictions, decisions, metrics


def fit_full_coefficients(rows):
    x = [feature_vector(r)[0] for r in rows]
    y = [math.log(r["actual_median_seconds"]) for r in rows]
    model = ridge_fit(x, y)
    names = feature_vector(rows[0])[1]
    mu, sd, beta = model
    out = [{"term": "intercept_log_seconds", "coefficient_standardized": float(beta[0]), "feature_mean": "", "feature_scale": ""}]
    for i, name in enumerate(names, start=1):
        out.append({"term": name, "coefficient_standardized": float(beta[i]), "feature_mean": float(mu[i-1]), "feature_scale": float(sd[i-1])})
    return out


def observed_component_diagnostics(event_profiles):
    rows = list(event_profiles.values())
    out = []
    pairs = [
        ("shuffle_total_bytes", lambda r: r["shuffle_read_bytes"] + r["shuffle_write_bytes"]),
        ("executor_cpu_time_ns", lambda r: r["executor_cpu_time_ns"]),
        ("imbalance_ratio", lambda r: r["max_stage_max_median_ratio"]),
        ("spill_total_bytes", lambda r: r["memory_bytes_spilled"] + r["disk_bytes_spilled"]),
        ("jvm_gc_time_ms", lambda r: r["jvm_gc_time_ms"]),
        ("peak_execution_memory_bytes", lambda r: r["max_peak_execution_memory_bytes"]),
    ]
    # Profiles are matched with Oracle median runtime per key/strategy later.
    return out


def fmt(x):
    if x is None or (isinstance(x, float) and not math.isfinite(x)):
        return "undefined"
    return f"{x:.6f}"


def main():
    if PARTITIONS < 1 or SALT_BUCKETS < 2 or REPLICATION_COPIES < 1 or RIDGE_ALPHA < 0:
        raise ValueError("Invalid partitions, salt buckets, replication copies or ridge alpha")

    missing = [str(p) for p in INPUTS.values() if not p.exists()]
    if missing:
        raise FileNotFoundError("Missing required project inputs:\n" + "\n".join(missing))

    run_stamp = datetime.now(timezone.utc).strftime("run_%Y%m%d_%H%M%S")
    base_out = ROOT / "results/package1_cost_model_completion_v1"
    out_dir = base_out / run_stamp
    suffix = 1
    while out_dir.exists():
        out_dir = base_out / f"{run_stamp}_{suffix}"
        suffix += 1
    out_dir.mkdir(parents=True, exist_ok=False)

    skew = load_skew()
    sizes = file_size_features(skew)
    oracle = load_summary(INPUTS["oracle_summary"], STRATEGY_MAP_ORACLE, "exact_frequency")
    sampled = load_summary(INPUTS["sampled_summary"], STRATEGY_MAP_SAMPLED, "estimated_frequency", is_sampled=True)
    oracle_validation_count = load_validation(INPUTS["oracle_validation"])
    sampled_validation_count = load_validation(INPUTS["sampled_validation"])
    sampled_coverage_rows = load_coverage(INPUTS["sampled_coverage"])
    event_profiles = load_event_profiles()

    if len(oracle) != 104 or len(sampled) != 104:
        raise ValueError(f"Expected 104 Oracle and sampled summary rows; found {len(oracle)} and {len(sampled)}")
    if oracle_validation_count != 104 or sampled_validation_count != 104:
        raise ValueError("Expected 104 passing validation rows per campaign")
    if len(event_profiles) != 104:
        raise ValueError(f"Expected 104 measured Oracle event profiles, found {len(event_profiles)}")

    oracle_keys = {(d, k) for d, k, _ in oracle}
    sampled_keys = {(d, k) for d, k, _ in sampled}
    if oracle_keys != sampled_keys or len(oracle_keys) != 26:
        raise ValueError("Oracle and sampled key group sets do not match exactly")
    for key in oracle:
        if key not in sampled:
            raise ValueError(f"Sampled strategy missing Oracle key/strategy combination: {key}")
        if key not in event_profiles:
            raise ValueError(f"Missing measured Oracle event profile: {key}")

    oracle_features = build_features(oracle, skew, sizes, "ORACLE")
    sampled_features = build_features(sampled, skew, sizes, "SAMPLED_15PCT_SEED42")

    # Assert inference features exclude observed runtime/event metrics.
    forbidden = {"actual_median_seconds", "shuffle_read_bytes", "shuffle_write_bytes", "executor_cpu_time_ns", "executor_run_time_ms", "memory_bytes_spilled", "disk_bytes_spilled"}
    feature_names = set(feature_vector(oracle_features[0])[1])
    if feature_names & forbidden:
        raise RuntimeError(f"Post-execution leakage detected in features: {feature_names & forbidden}")

    input_audit_rows = [
        {"input_name": name, "path": str(path), "exists": path.exists(), "bytes": path.stat().st_size if path.is_file() else ""}
        for name, path in INPUTS.items()
    ]
    write_csv(out_dir / "input_audit.csv", input_audit_rows)
    write_csv(out_dir / "sampled_oracle_coverage_input.csv", sampled_coverage_rows)
    write_csv(out_dir / "oracle_preexecution_cost_features.csv", oracle_features)
    write_csv(out_dir / "sampled_preexecution_cost_features.csv", sampled_features)

    # Join the actual Oracle event profiles to an audit table, separate from model predictors.
    event_join_rows = []
    for r in oracle_features:
        ep = event_profiles[(r["dataset"], r["key"], r["strategy"])]
        event_join_rows.append({
            "dataset": r["dataset"], "key": r["key"], "strategy": r["strategy"],
            "oracle_median_seconds": r["actual_median_seconds"],
            "median_shuffle_read_bytes": ep["shuffle_read_bytes"],
            "median_shuffle_write_bytes": ep["shuffle_write_bytes"],
            "median_executor_cpu_time_ns": ep["executor_cpu_time_ns"],
            "median_executor_run_time_ms": ep["executor_run_time_ms"],
            "median_imbalance_ratio": ep["max_stage_max_median_ratio"],
            "median_memory_bytes_spilled": ep["memory_bytes_spilled"],
            "median_disk_bytes_spilled": ep["disk_bytes_spilled"],
            "median_jvm_gc_time_ms": ep["jvm_gc_time_ms"],
            "median_peak_execution_memory_bytes": ep["max_peak_execution_memory_bytes"],
            "measured_event_rows": ep["measured_event_rows"],
            "use_as_preexecution_predictor": "NO_DIAGNOSTICS_ONLY",
        })
    write_csv(out_dir / "oracle_observed_event_component_audit.csv", event_join_rows)

    campaign_outputs = {}
    for label, rows in (("ORACLE", oracle_features), ("SAMPLED_15PCT_SEED42", sampled_features)):
        pred, decisions, metrics = evaluate_lodo(rows)
        campaign_outputs[label] = (pred, decisions, metrics)
        safe_label = label.lower()
        write_csv(out_dir / f"{safe_label}_lodo_predictions.csv", pred)
        write_csv(out_dir / f"{safe_label}_selector_decisions.csv", decisions)
        metric_rows = [{"metric": k, "value": v} for k, v in metrics.items()]
        write_csv(out_dir / f"{safe_label}_model_metrics.csv", metric_rows)
        write_csv(out_dir / f"{safe_label}_full_fit_coefficients.csv", fit_full_coefficients(rows))

    # Genuine pre-execution term ablations: remove a proxy term, refit on each
    # training fold, then evaluate only the held-out dataset.
    ablation_rows = []
    models = [("FULL_PREEXECUTION_COMPONENTS", frozenset())]
    for component in COMPONENTS:
        models.append((f"WITHOUT_{component.upper()}_TERM", frozenset({component})))
    for campaign, rows in (("ORACLE", oracle_features), ("SAMPLED_15PCT_SEED42", sampled_features)):
        for model_name, omitted in models:
            pred, decisions, metrics = evaluate_lodo(rows, omitted=omitted)
            ablation_rows.append({
                "campaign": campaign, "model": model_name,
                "omitted_component": ",".join(sorted(omitted)) or "NONE",
                **metrics,
            })
    write_csv(out_dir / "preexecution_cost_term_ablation_lodo.csv", ablation_rows)

    # Compare common strategies using paired keys within each campaign, descriptively.
    transfer_rows = []
    common = ["NO_CHANGE", "BROADCAST", "SALTING"]
    for ds, key in sorted(oracle_keys):
        o_best = min(common, key=lambda s: oracle[(ds, key, s)]["median_seconds"])
        s_best = min(common, key=lambda s: sampled[(ds, key, s)]["median_seconds"])
        applied = oracle[(ds, key, s_best)]["median_seconds"]
        best = oracle[(ds, key, o_best)]["median_seconds"]
        transfer_rows.append({
            "dataset": ds, "key": key,
            "oracle_common_three_winner": o_best,
            "sampled_common_three_winner": s_best,
            "winner_agreement": o_best == s_best,
            "sampled_winner_actual_oracle_seconds": applied,
            "oracle_best_common_three_seconds": best,
            "descriptive_oracle_regret_percent": (applied / best - 1.0) * 100.0,
        })
    write_csv(out_dir / "oracle_sampled_common_three_transfer.csv", transfer_rows)

    # Explicit replication estimates; this is a pre-execution estimate under
    # configured number of executor copies, not an observed Spark metric.
    replication_rows = []
    for ds, sz in sizes.items():
        estimate = sz["customer_parquet_bytes"] * REPLICATION_COPIES
        replication_rows.append({
            "dataset": ds,
            "dimension": "customer.parquet (TPC-DS SF1)",
            "dimension_parquet_bytes": sz["customer_parquet_bytes"],
            "assumed_executor_copies": REPLICATION_COPIES,
            "estimated_broadcast_replication_bytes": estimate,
            "measurement_type": "PREEXECUTION_PARQUET_SIZE_ESTIMATE",
            "limitation": "Parquet bytes are a planning proxy; Spark serialized BroadcastExchange size may differ.",
        })
    write_csv(out_dir / "broadcast_replication_size_estimates.csv", replication_rows)

    # Human-readable summary.
    oracle_m = campaign_outputs["ORACLE"][2]
    sampled_m = campaign_outputs["SAMPLED_15PCT_SEED42"][2]
    ab_by_campaign = defaultdict(dict)
    for r in ablation_rows:
        ab_by_campaign[r["campaign"]][r["model"]] = r

    report = []
    report.append("BD-03 PACKAGE 1: PRE-EXECUTION COST MODEL COMPLETION")
    report.append(f"Generated UTC: {datetime.now(timezone.utc).isoformat()}")
    report.append(f"Project root: {ROOT}")
    report.append("")
    report.append("INPUT AND INTEGRITY CHECKS")
    report.append(f"Oracle strategy summary rows: {len(oracle)} (expected 104)")
    report.append(f"Sampled strategy summary rows: {len(sampled)} (expected 104)")
    report.append(f"Oracle validation rows passing: {oracle_validation_count}/104")
    report.append(f"Sampled validation rows passing: {sampled_validation_count}/104")
    report.append(f"Oracle measured event profiles: {len(event_profiles)} (expected 104)")
    report.append(f"Matched heavy-key groups: {len(oracle_keys)}")
    report.append(f"Sampled Oracle coverage rows: {len(sampled_coverage_rows)}")
    report.append(f"Pre-execution feature columns: {', '.join(feature_names)}")
    report.append("Post-execution predictor leakage check: PASS")
    report.append("")
    report.append("PRE-EXECUTION COST MODEL LODO RESULTS")
    for label, m in (("ORACLE", oracle_m), ("SAMPLED_15PCT_SEED42", sampled_m)):
        report.append(
            f"{label}: MAPE={fmt(m['lodo_mape_percent'])}%; Spearman={fmt(m['lodo_spearman'])}; "
            f"selector_accuracy={fmt(m['selector_accuracy_percent'])}%; mean_regret={fmt(m['mean_regret_percent'])}%; "
            f"groups_within_10pct={fmt(m['groups_within_10pct_regret_percent'])}%"
        )
    report.append("")
    report.append("PRE-EXECUTION COST-TERM ABLATIONS (LODO)")
    for campaign in ("ORACLE", "SAMPLED_15PCT_SEED42"):
        report.append(campaign)
        for model_name, item in ab_by_campaign[campaign].items():
            report.append(
                f"  {model_name}: MAPE={fmt(item['lodo_mape_percent'])}%; "
                f"Spearman={fmt(item['lodo_spearman'])}; "
                f"accuracy={fmt(item['selector_accuracy_percent'])}%; "
                f"mean_regret={fmt(item['mean_regret_percent'])}%"
            )
    report.append("")
    report.append("BROADCAST REPLICATION ESTIMATE")
    report.append(f"Assumed executor copies: {REPLICATION_COPIES}")
    report.append("Dimension bytes are based on Parquet file size; serialized BroadcastExchange size is not measured.")
    report.append("This is a documented pre-execution estimate, not observed replicated network bytes.")
    report.append("")
    report.append("IMPORTANT LIMITATIONS")
    report.append("1. Only three synthetic Zipf datasets and 26 isolated heavy-key groups are available for LODO evaluation.")
    report.append("2. The analytical cost terms are pre-execution proxies with declared plan multipliers; coefficients are calibrated on training folds.")
    report.append("3. The local benchmark's single execution environment limits generalization and replication-factor evidence.")
    report.append("4. Split methods differ: Oracle exact-frequency split and sampled-estimate split are not the same implementation.")
    report.append("5. The results do not replace JOB multiway workloads, BPAG-R paper validation, Catalyst integration, or SF5-SF10/multi-node evidence.")
    report.append("6. Do not claim evaluator targets pass unless the corresponding reported metric actually meets the target.")
    report.append("")
    report.append("EVALUATOR TARGET CHECKS (ORACLE LODO)")
    report.append(f"MAPE <=25%: {'PASS' if oracle_m['lodo_mape_percent'] <= 25 else 'NOT_MET'} ({fmt(oracle_m['lodo_mape_percent'])}%)")
    rho = oracle_m["lodo_spearman"]
    report.append(f"Spearman >=0.80: {'PASS' if math.isfinite(rho) and rho >= 0.80 else 'NOT_MET'} ({fmt(rho)})")
    report.append(f"Selector accuracy >=80%: {'PASS' if oracle_m['selector_accuracy_percent'] >= 80 else 'NOT_MET'} ({fmt(oracle_m['selector_accuracy_percent'])}%)")
    report.append(f"At least 90% groups regret <=10%: {'PASS' if oracle_m['groups_within_10pct_regret_percent'] >= 90 else 'NOT_MET'} ({fmt(oracle_m['groups_within_10pct_regret_percent'])}%)")
    report.append("SAMPLED CAMPAIGN TARGET CHECKS")
    report.append(f"MAPE <=25%: {'PASS' if sampled_m['lodo_mape_percent'] <= 25 else 'NOT_MET'} ({fmt(sampled_m['lodo_mape_percent'])}%)")
    srho = sampled_m["lodo_spearman"]
    report.append(f"Spearman >=0.80: {'PASS' if math.isfinite(srho) and srho >= 0.80 else 'NOT_MET'} ({fmt(srho)})")
    report.append(f"Selector accuracy >=80%: {'PASS' if sampled_m['selector_accuracy_percent'] >= 80 else 'NOT_MET'} ({fmt(sampled_m['selector_accuracy_percent'])}%)")
    report.append(f"At least 90% groups regret <=10%: {'PASS' if sampled_m['groups_within_10pct_regret_percent'] >= 90 else 'NOT_MET'} ({fmt(sampled_m['groups_within_10pct_regret_percent'])}%)")
    report.append("")
    report.append("FINAL STATUS: INPUTS_VALIDATED_AND_PREEXECUTION_MODEL_EVALUATED")
    report.append("This status means the package ran and generated evaluated results; it is not a blanket evaluator-completion claim.")

    (out_dir / "package1_cost_model_completion_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")

    manifest = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "project_root": str(ROOT),
        "output_dir": str(out_dir),
        "oracle_summary_rows": len(oracle),
        "sampled_summary_rows": len(sampled),
        "oracle_event_profiles": len(event_profiles),
        "oracle_validation_rows": oracle_validation_count,
        "sampled_validation_rows": sampled_validation_count,
        "sampled_coverage_rows": len(sampled_coverage_rows),
        "key_groups": len(oracle_keys),
        "partitions": PARTITIONS,
        "salt_buckets": SALT_BUCKETS,
        "replication_copies_assumption": REPLICATION_COPIES,
        "ridge_alpha": RIDGE_ALPHA,
        "oracle_metrics": {k: (v if math.isfinite(v) else None) for k, v in oracle_m.items()},
        "sampled_metrics": {k: (v if math.isfinite(v) else None) for k, v in sampled_m.items()},
        "post_execution_predictors_used": False,
        "broadcast_replication_is_estimated_not_observed": True,
    }
    (out_dir / "package1_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    latest_file = ROOT / "results/package1_cost_model_completion_v1/latest_run.txt"
    latest_file.parent.mkdir(parents=True, exist_ok=True)
    latest_file.write_text(str(out_dir.relative_to(ROOT)) + "\n", encoding="utf-8")

    print("\n========== BD-03 PACKAGE 1 COMPLETE ==========")
    print("Oracle: MAPE", fmt(oracle_m["lodo_mape_percent"]), "% | Spearman", fmt(oracle_m["lodo_spearman"]))
    print("Oracle selector accuracy:", fmt(oracle_m["selector_accuracy_percent"]), "%")
    print("Oracle mean regret:", fmt(oracle_m["mean_regret_percent"]), "%")
    print("Oracle groups within 10% regret:", fmt(oracle_m["groups_within_10pct_regret_percent"]), "%")
    print("Outputs:", out_dir)
    print("Report:", out_dir / "package1_cost_model_completion_report.txt")
    print("PASS: package completed; inspect metric statuses and limitations in report.")


if __name__ == "__main__":
    main()
