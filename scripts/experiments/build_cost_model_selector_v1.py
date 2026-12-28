import csv
import math
from pathlib import Path
from collections import defaultdict
import numpy as np

ROOT = Path.cwd()
OUT = ROOT / "results" / "cost_model_v1"
OUT.mkdir(parents=True, exist_ok=True)

FEATURE_FILE = ROOT / "results" / "skew_statistics.csv"
RUN_FILE = ROOT / "results/controlled_benchmark/full_matrix_v3/measured_run_cost_features.csv"
PROFILE_FILE = ROOT / "results/controlled_benchmark/full_matrix_v3/observed_cost_profile_v3.csv"
EXACT_DIR = ROOT / "results" / "exact_key_counts"

SELECTABLE = {"NO_CHANGE", "SALTING", "BROADCAST", "SPLIT"}
ALL_REQUIRED = SELECTABLE | {"AQE"}

def read_csv(path):
    if not path.exists():
        raise FileNotFoundError(f"Required input not found: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
        if not reader.fieldnames:
            raise ValueError(f"No CSV header found in {path}")
        return [c.strip() for c in reader.fieldnames], rows

def find_col(columns, candidates):
    lookup = {c.lower().strip(): c for c in columns}
    for candidate in candidates:
        if candidate.lower() in lookup:
            return lookup[candidate.lower()]
    return None

def normalise_strategy(value):
    s = str(value or "").strip().upper()
    if "AQE" in s:
        return "AQE"
    if "NO_CHANGE" in s or s in {"NOCHANGE", "DEFAULT", "BASELINE"}:
        return "NO_CHANGE"
    if "BROADCAST" in s:
        return "BROADCAST"
    if "SALT" in s:
        return "SALTING"
    if "SPLIT" in s or "BPAG" in s:
        return "SPLIT"
    return None

def find_time_column(columns):
    exact = [
        "elapsed_seconds", "elapsed_sec", "run_elapsed_seconds",
        "run_time_seconds", "runtime_seconds", "wall_clock_seconds",
        "duration_seconds", "median_elapsed_seconds",
        "median_runtime_seconds", "median_seconds", "median_time_seconds",
        "elapsed_ms", "median_elapsed_ms", "run_time_ms",
    ]
    col = find_col(columns, exact)
    if col:
        return col

    candidates = []
    for c in columns:
        x = c.lower()
        if any(term in x for term in ("elapsed", "runtime", "wall_clock", "run_time")):
            if not any(bad in x for bad in ("q1", "q3", "std", "variance", "ratio")):
                candidates.append(c)
    return candidates[0] if candidates else None

def number(value, label):
    try:
        x = float(value)
        if not math.isfinite(x):
            raise ValueError
        return x
    except Exception:
        raise ValueError(f"Invalid numeric value for {label}: {value!r}")

def to_seconds(column, value):
    x = number(value, column)
    name = column.lower()
    if "_ms" in name or "millisecond" in name:
        return x / 1000.0
    return x

def load_timing_data():
    errors = []
    for path in (RUN_FILE, PROFILE_FILE):
        if not path.exists():
            errors.append(f"Missing: {path}")
            continue

        columns, rows = read_csv(path)
        dataset_col = find_col(columns, ["dataset", "dataset_name"])
        strategy_col = find_col(columns, ["strategy", "strategy_name", "method"])
        time_col = find_time_column(columns)

        if not dataset_col or not strategy_col or not time_col:
            errors.append(
                f"{path.name}: detected columns={columns}; "
                f"dataset={dataset_col}, strategy={strategy_col}, time={time_col}"
            )
            continue

        grouped = defaultdict(list)
        for row in rows:
            dataset = str(row.get(dataset_col, "")).strip()
            strategy = normalise_strategy(row.get(strategy_col))
            raw_time = row.get(time_col)
            if not dataset or strategy not in ALL_REQUIRED or raw_time in (None, ""):
                continue
            seconds = to_seconds(time_col, raw_time)
            if seconds > 0:
                grouped[(dataset, strategy)].append(seconds)

        if grouped:
            result = {}
            for key, values in grouped.items():
                values = sorted(values)
                mid = len(values) // 2
                median = (
                    values[mid] if len(values) % 2
                    else (values[mid - 1] + values[mid]) / 2.0
                )
                result[key] = {
                    "median_seconds": median,
                    "run_count": len(values),
                    "source_file": path.name,
                    "source_time_column": time_col,
                }

            present = {strategy for _, strategy in result}
            if SELECTABLE.issubset(present):
                return result
            errors.append(
                f"{path.name}: missing selectable strategies; found {sorted(present)}"
            )

    raise RuntimeError(
        "Could not build timing table from available V3 files.\n" + "\n".join(errors)
    )

def load_features():
    columns, rows = read_csv(FEATURE_FILE)
    required = [
        "dataset", "non_null_rows", "distinct_keys",
        "max_frequency", "mean_frequency", "hhi"
    ]
    missing = [c for c in required if c not in columns]
    if missing:
        raise ValueError(f"Missing feature columns in skew_statistics.csv: {missing}")

    features = {}
    for row in rows:
        d = row["dataset"].strip()
        n = number(row["non_null_rows"], "non_null_rows")
        distinct = number(row["distinct_keys"], "distinct_keys")
        maximum = number(row["max_frequency"], "max_frequency")
        mean = number(row["mean_frequency"], "mean_frequency")
        hhi = number(row["hhi"], "hhi")

        if n <= 0 or mean <= 0:
            raise ValueError(f"Invalid row/mean count for {d}")

        features[d] = {
            "rows": n,
            "distinct_keys": distinct,
            "max_frequency": maximum,
            "mean_frequency": mean,
            "hhi": hhi,
            "skew_ratio": maximum / mean,
            "max_key_share": maximum / n,
            "distinct_ratio": distinct / n,
        }

    return features

def model_vector(feature, strategy):
    # All predictors are available before the strategy executes.
    log_skew = math.log1p(feature["skew_ratio"])
    return [
        log_skew,
        feature["hhi"],
        1.0 if strategy == "SALTING" else 0.0,
        1.0 if strategy == "BROADCAST" else 0.0,
        1.0 if strategy == "SPLIT" else 0.0,
        log_skew if strategy == "SALTING" else 0.0,
        log_skew if strategy == "SPLIT" else 0.0,
    ]

FEATURE_NAMES = [
    "log1p_skew_ratio",
    "hhi",
    "salting_flag",
    "broadcast_flag",
    "split_flag",
    "salting_skew_interaction",
    "split_skew_interaction",
]

def fit_ridge(train_x, train_y, alpha=1.0):
    x = np.asarray(train_x, dtype=float)
    y = np.asarray(train_y, dtype=float)

    mu = x.mean(axis=0)
    sd = x.std(axis=0)
    sd[sd == 0] = 1.0
    z = (x - mu) / sd

    design = np.column_stack([np.ones(len(z)), z])
    penalty = np.eye(design.shape[1]) * alpha
    penalty[0, 0] = 0.0

    beta = np.linalg.solve(design.T @ design + penalty, design.T @ y)
    return mu, sd, beta

def predict_ridge(model, x):
    mu, sd, beta = model
    z = (np.asarray(x, dtype=float) - mu) / sd
    design = np.column_stack([np.ones(len(z)), z])
    return np.maximum(design @ beta, 1e-6)

def rank_values(values):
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

def spearman(a, b):
    if len(a) < 2:
        return float("nan")
    ra = np.asarray(rank_values(list(a)), dtype=float)
    rb = np.asarray(rank_values(list(b)), dtype=float)
    if np.std(ra) == 0 or np.std(rb) == 0:
        return float("nan")
    return float(np.corrcoef(ra, rb)[0, 1])

def write_csv(path, rows, columns=None):
    if not rows and not columns:
        raise ValueError(f"No rows or columns supplied for {path}")
    columns = columns or list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)

def make_oracle_heavy_key_list(features):
    output = []
    for dataset, meta in features.items():
        folder = EXACT_DIR / dataset
        files = sorted(folder.glob("*.csv")) if folder.exists() else []
        if not files:
            raise FileNotFoundError(f"No exact key-count CSV found for {dataset}: {folder}")

        loaded = 0
        for path in files:
            cols, rows = read_csv(path)
            key_col = find_col(cols, ["ss_customer_sk", "key", "join_key"])
            count_col = find_col(cols, ["key_count", "frequency", "count"])
            if not key_col or not count_col:
                continue

            for row in rows:
                key = row.get(key_col, "")
                freq = number(row.get(count_col), "exact key frequency")
                share = freq / meta["rows"]
                if share > 0.01:
                    output.append({
                        "dataset": dataset,
                        "key": key,
                        "exact_frequency": int(freq),
                        "input_rows": int(meta["rows"]),
                        "frequency_share": share,
                        "oracle_threshold": "> 1% of input rows",
                    })
            loaded += 1
        if loaded == 0:
            raise ValueError(f"Could not parse exact key-count columns for {dataset}")

    write_csv(
        OUT / "oracle_heavy_key_groups_gt1pct.csv",
        output,
        [
            "dataset", "key", "exact_frequency", "input_rows",
            "frequency_share", "oracle_threshold"
        ],
    )
    return output

def main():
    features = load_features()
    timings = load_timing_data()

    datasets = sorted(set(features) & {d for d, _ in timings})
    strategies = sorted(SELECTABLE)

    if len(datasets) < 4:
        raise RuntimeError(f"Expected at least 4 datasets; found {datasets}")

    missing = [
        (d, s) for d in datasets for s in ALL_REQUIRED
        if (d, s) not in timings
    ]
    if missing:
        raise RuntimeError(f"Missing dataset/strategy timing combinations: {missing}")

    # Save the pre-execution feature table.
    feature_rows = []
    for d in datasets:
        f = features[d]
        feature_rows.append({
            "dataset": d,
            "input_rows": int(f["rows"]),
            "distinct_keys": int(f["distinct_keys"]),
            "max_frequency": int(f["max_frequency"]),
            "mean_frequency": f["mean_frequency"],
            "skew_ratio_max_to_mean": f["skew_ratio"],
            "max_key_share": f["max_key_share"],
            "distinct_key_ratio": f["distinct_ratio"],
            "hhi": f["hhi"],
        })
    write_csv(OUT / "preexecution_dataset_features.csv", feature_rows)

    # Build dataset-strategy observations from the five measured runs.
    observations = []
    for d in datasets:
        for s in sorted(ALL_REQUIRED):
            item = timings[(d, s)]
            observations.append({
                "dataset": d,
                "strategy": s,
                "median_elapsed_seconds": item["median_seconds"],
                "run_count": item["run_count"],
                "source_file": item["source_file"],
                "source_time_column": item["source_time_column"],
            })
    write_csv(OUT / "cost_model_observations.csv", observations)

    # Leave one complete dataset out per fold.
    cv_predictions = []
    for heldout in datasets:
        train_x, train_y = [], []
        test_rows = []

        for d in datasets:
            for s in strategies:
                y = timings[(d, s)]["median_seconds"]
                x = model_vector(features[d], s)
                if d == heldout:
                    test_rows.append((d, s, x, y))
                else:
                    train_x.append(x)
                    train_y.append(y)

        model = fit_ridge(train_x, train_y, alpha=1.0)
        preds = predict_ridge(model, [r[2] for r in test_rows])

        for (d, s, _, actual), predicted in zip(test_rows, preds):
            cv_predictions.append({
                "dataset": d,
                "strategy": s,
                "actual_median_seconds": actual,
                "predicted_seconds_lodo": float(predicted),
                "absolute_percentage_error": abs(float(predicted) - actual) / actual * 100.0,
                "held_out_dataset": heldout,
            })

    write_csv(OUT / "cost_model_lodo_predictions.csv", cv_predictions)

    actuals = [r["actual_median_seconds"] for r in cv_predictions]
    preds = [r["predicted_seconds_lodo"] for r in cv_predictions]
    mape = float(np.mean([
        abs(p - a) / a for a, p in zip(actuals, preds)
    ]) * 100.0)
    rho = spearman(actuals, preds)

    # Select the predicted cheapest strategy for each held-out dataset.
    decisions = []
    for d in datasets:
        fold_rows = [r for r in cv_predictions if r["dataset"] == d]
        chosen = min(fold_rows, key=lambda r: r["predicted_seconds_lodo"])
        actual_best = min(
            strategies,
            key=lambda s: timings[(d, s)]["median_seconds"]
        )
        chosen_actual = timings[(d, chosen["strategy"])]["median_seconds"]
        best_actual = timings[(d, actual_best)]["median_seconds"]
        aqe_time = timings[(d, "AQE")]["median_seconds"]

        decisions.append({
            "dataset": d,
            "selector_choice_lodo": chosen["strategy"],
            "exhaustive_best_strategy": actual_best,
            "choice_matches_exhaustive_best": chosen["strategy"] == actual_best,
            "chosen_strategy_actual_seconds": chosen_actual,
            "exhaustive_best_actual_seconds": best_actual,
            "regret_percent": (chosen_actual / best_actual - 1.0) * 100.0,
            "aqe_median_seconds": aqe_time,
            "selector_actual_speedup_vs_aqe": aqe_time / chosen_actual,
            "evaluation_level": "dataset/query-level; not per-key-group",
        })
    write_csv(OUT / "selector_lodo_decisions.csv", decisions)

    accuracy = sum(r["choice_matches_exhaustive_best"] for r in decisions) / len(decisions) * 100.0
    mean_regret = float(np.mean([r["regret_percent"] for r in decisions]))
    within_10 = sum(r["regret_percent"] <= 10.0 for r in decisions) / len(decisions) * 100.0

    metrics = [
        {"metric": "LODO cost-model MAPE percent", "value": mape,
         "evaluator_target": "<= 25%", "status": "PASS" if mape <= 25.0 else "NOT_MET"},
        {"metric": "LODO Spearman correlation", "value": rho,
         "evaluator_target": ">= 0.80", "status": "PASS" if math.isfinite(rho) and rho >= 0.80 else "NOT_MET"},
        {"metric": "Selector accuracy percent", "value": accuracy,
         "evaluator_target": ">= 80% (evaluator target is per key group)",
         "status": "PASS_AT_DATASET_LEVEL" if accuracy >= 80.0 else "NOT_MET"},
        {"metric": "Mean selector regret percent", "value": mean_regret,
         "evaluator_target": "<= 10% preferred", "status": "REVIEW"},
        {"metric": "Dataset groups within 10% regret percent", "value": within_10,
         "evaluator_target": ">= 90% of key groups (not established here)",
         "status": "DATASET_LEVEL_ONLY"},
    ]
    write_csv(OUT / "cost_model_selector_metrics.csv", metrics)

    # Final fitted model for use as the current selector prototype.
    final_x, final_y = [], []
    for d in datasets:
        for s in strategies:
            final_x.append(model_vector(features[d], s))
            final_y.append(timings[(d, s)]["median_seconds"])
    final_model = fit_ridge(final_x, final_y, alpha=1.0)
    mu, sd, beta = final_model

    coefficient_rows = [{
        "term": "intercept",
        "coefficient_standardized": float(beta[0]),
    }]
    for i, name in enumerate(FEATURE_NAMES, start=1):
        coefficient_rows.append({
            "term": name,
            "coefficient_standardized": float(beta[i]),
        })
    write_csv(OUT / "cost_model_coefficients.csv", coefficient_rows)

    final_predictions = []
    for d in datasets:
        candidate_rows = []
        for s in strategies:
            pred = float(predict_ridge(
                final_model, [model_vector(features[d], s)]
            )[0])
            candidate_rows.append((s, pred))
            final_predictions.append({
                "dataset": d,
                "strategy": s,
                "predicted_seconds_full_fit": pred,
                "fit_scope": "all available V3 datasets; use LODO metrics for evaluation",
            })
    write_csv(OUT / "selector_final_cost_predictions.csv", final_predictions)

    heavy = make_oracle_heavy_key_list(features)

    print("\n========== COST MODEL + SELECTOR V1 ==========")
    print("Datasets:", len(datasets))
    print("Measured dataset/strategy observations:", len(observations))
    print("Four selector strategies:", ", ".join(strategies))
    print("AQE retained as comparator baseline.")
    print("Oracle heavy-key groups above 1%:", len(heavy))
    print("\nLODO MAPE (%):", round(mape, 3))
    print("LODO Spearman:", round(rho, 4) if math.isfinite(rho) else "undefined")
    print("Dataset-level selector accuracy (%):", round(accuracy, 2))
    print("Mean dataset-level regret (%):", round(mean_regret, 2))
    print("Dataset groups within 10% regret (%):", round(within_10, 2))
    print("\nSaved outputs under:", OUT)
    print("PASS: model and selector artifacts created.")
    print("IMPORTANT: this is dataset/query-level validation, not per-key-group validation.")

if __name__ == "__main__":
    main()
