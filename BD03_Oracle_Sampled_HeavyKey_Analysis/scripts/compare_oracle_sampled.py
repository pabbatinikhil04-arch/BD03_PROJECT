#!/usr/bin/env python3
"""Compare sampled heavy-key candidates with exact Oracle >1% keys.

Selection uses ONLY sampled estimated_frequency. Exact key counts are joined
only afterwards for benchmark correctness checks; they do not select keys.
"""
from __future__ import annotations
import csv
import re
import sys
from pathlib import Path
from collections import defaultdict

ROOT = Path.cwd()
DATASETS = ("zipf-1.0", "zipf-1.5", "zipf-2.0")
THRESHOLD = 0.01
ORACLE_FILE = ROOT / "results/cost_model_v1/oracle_heavy_key_groups_gt1pct.csv"
SKEW_FILE = ROOT / "results/skew_statistics.csv"
EXACT_ROOT = ROOT / "results/exact_key_counts"
ESTIMATE_ROOT = ROOT / "results/bpag_r/sampling_accuracy"
OUT = ROOT / "results/oracle_sampled_v1"


def read_csv(path: Path):
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            raise ValueError(f"Missing CSV header: {path}")
        return reader.fieldnames, list(reader)


def write_csv(path: Path, rows, fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def required_col(fields, candidates, path):
    lookup = {x.lower(): x for x in fields}
    for c in candidates:
        if c.lower() in lookup:
            return lookup[c.lower()]
    raise ValueError(f"Cannot find one of {candidates} in {path}; columns={fields}")


def load_exact(dataset):
    folder = EXACT_ROOT / dataset
    files = sorted(folder.glob("*.csv"))
    if not files:
        raise FileNotFoundError(f"No exact key-count CSVs: {folder}")
    result = {}
    for path in files:
        fields, rows = read_csv(path)
        key_col = required_col(fields, ["ss_customer_sk", "key", "join_key"], path)
        freq_col = required_col(fields, ["key_count", "frequency", "count"], path)
        for row in rows:
            key = str(row[key_col]).strip()
            freq = int(float(row[freq_col]))
            if key in result and result[key] != freq:
                raise ValueError(f"Conflicting exact count for {dataset}/{key}")
            result[key] = freq
    return result


def main():
    for p in (ORACLE_FILE, SKEW_FILE, ESTIMATE_ROOT):
        if not p.exists():
            raise FileNotFoundError(p)

    _, oracle_rows = read_csv(ORACLE_FILE)
    oracle = defaultdict(set)
    for row in oracle_rows:
        d = row["dataset"].strip()
        if d in DATASETS:
            oracle[d].add(str(row["key"]).strip())

    skew_fields, skew_rows = read_csv(SKEW_FILE)
    dcol = required_col(skew_fields, ["dataset"], SKEW_FILE)
    ncol = required_col(skew_fields, ["non_null_rows", "input_rows"], SKEW_FILE)
    input_rows = {r[dcol].strip(): int(float(r[ncol])) for r in skew_rows}

    exact_maps = {d: load_exact(d) for d in DATASETS}

    candidate_summary = []
    candidate_count_rows = []
    aggregate = defaultdict(lambda: {"tp": 0, "fp": 0, "fn": 0, "files": 0})
    processed_files = 0

    for dataset in DATASETS:
        n = input_rows.get(dataset)
        if not n:
            raise ValueError(f"Missing positive row count for {dataset}")

        patterns = [f"estimates_{dataset}_3pct_seed*.csv", f"estimates_{dataset}_15pct_seed*.csv"]
        estimate_files = []
        for pattern in patterns:
            estimate_files.extend(ESTIMATE_ROOT.glob(pattern))
        estimate_files = sorted(set(estimate_files))
        if not estimate_files:
            raise FileNotFoundError(f"No sampling estimate CSVs for {dataset} in {ESTIMATE_ROOT}")

        for path in estimate_files:
            match = re.search(r"_(3|15)pct_seed(\d+)\.csv$", path.name)
            if not match:
                continue
            rate_pct, seed = match.group(1), match.group(2)
            rate = int(rate_pct) / 100.0
            fields, rows = read_csv(path)
            key_col = required_col(fields, ["key"], path)
            est_col = required_col(fields, ["estimated_frequency"], path)
            sampled_col = required_col(fields, ["sampled_count"], path)

            selected = {}
            for row in rows:
                key = str(row[key_col]).strip()
                estimate = float(row[est_col])
                sampled_count = int(float(row[sampled_col]))
                # Strictly pre-execution sampled selection rule.
                if estimate / n > THRESHOLD:
                    if key not in exact_maps[dataset]:
                        raise ValueError(
                            f"Sampled key absent from exact counts: {dataset}/{key} ({path.name})"
                        )
                    selected[key] = (estimate, sampled_count)

            oracle_set = oracle[dataset]
            sample_set = set(selected)
            tp = len(oracle_set & sample_set)
            fp = len(sample_set - oracle_set)
            fn = len(oracle_set - sample_set)
            precision = tp / (tp + fp) if tp + fp else 0.0
            recall = tp / (tp + fn) if tp + fn else 0.0
            f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0

            row = {
                "dataset": dataset,
                "sample_rate": rate,
                "sample_seed": seed,
                "input_rows": n,
                "oracle_heavy_key_count": len(oracle_set),
                "sampled_candidate_count": len(sample_set),
                "true_positives": tp,
                "false_positives": fp,
                "false_negatives": fn,
                "precision": precision,
                "recall": recall,
                "f1": f1,
                "selection_rule": "estimated_frequency / input_rows > 0.01",
                "exact_counts_used_for_selection": "NO",
            }
            candidate_summary.append(row)

            # Benchmark-compatible input. exact_frequency is supplied ONLY
            # for post-selection data verification by the benchmark harness.
            list_rows = []
            for key, (estimate, sampled_count) in sorted(selected.items(), key=lambda x: int(x[0])):
                exact_freq = exact_maps[dataset][key]
                list_rows.append({
                    "dataset": dataset,
                    "key": key,
                    "exact_frequency": exact_freq,
                    "input_rows": n,
                    "frequency_share": estimate / n,
                    "estimated_frequency": estimate,
                    "sampled_count": sampled_count,
                    "sample_rate": rate,
                    "sample_seed": seed,
                    "frequency_source": "sampled_estimate",
                    "exact_frequency_role": "validation_only_not_selection",
                })
                candidate_count_rows.append({
                    "dataset": dataset,
                    "sample_rate": rate,
                    "sample_seed": seed,
                    "key": key,
                    "sampled_count": sampled_count,
                    "estimated_frequency": estimate,
                    "estimated_share": estimate / n,
                    "exact_frequency_validation_only": exact_freq,
                    "oracle_heavy_key": key in oracle_set,
                })

            out_name = f"{dataset}_{rate_pct}pct_seed{seed}_benchmark_keys.csv"
            write_csv(
                OUT / "sampled_candidate_lists" / f"{rate_pct}pct" / out_name,
                list_rows,
                ["dataset", "key", "exact_frequency", "input_rows", "frequency_share",
                 "estimated_frequency", "sampled_count", "sample_rate", "sample_seed",
                 "frequency_source", "exact_frequency_role"],
            )

            a = aggregate[(dataset, rate_pct)]
            a["tp"] += tp
            a["fp"] += fp
            a["fn"] += fn
            a["files"] += 1
            processed_files += 1

    write_csv(
        OUT / "oracle_vs_sampled_seed_comparison.csv",
        candidate_summary,
        list(candidate_summary[0].keys()),
    )
    write_csv(
        OUT / "sampled_candidate_keys_all_seeds.csv",
        candidate_count_rows,
        list(candidate_count_rows[0].keys()) if candidate_count_rows else [
            "dataset", "sample_rate", "sample_seed", "key", "sampled_count",
            "estimated_frequency", "estimated_share", "exact_frequency_validation_only",
            "oracle_heavy_key"
        ],
    )

    aggregated_rows = []
    for (dataset, rate_pct), a in sorted(aggregate.items()):
        tp, fp, fn = a["tp"], a["fp"], a["fn"]
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        aggregated_rows.append({
            "dataset": dataset,
            "sample_rate": int(rate_pct) / 100.0,
            "seed_files": a["files"],
            "mean_seed_precision_from_counts": precision,
            "mean_seed_recall_from_counts": recall,
            "mean_seed_f1_from_counts": f1,
            "interpretation": "pooled counts across seeds; not mean of per-seed metrics",
        })
    write_csv(OUT / "oracle_vs_sampled_pooled_summary.csv", aggregated_rows,
              list(aggregated_rows[0].keys()))

    report = [
        "BD-03 ORACLE VS SAMPLED HEAVY-KEY COMPARISON",
        f"Datasets: {', '.join(DATASETS)}",
        f"Oracle threshold: estimated/exact frequency share > {THRESHOLD:.2%}",
        f"Sampling estimate files processed: {processed_files}",
        f"Oracle key groups: {sum(len(oracle[d]) for d in DATASETS)}",
        "Selection uses estimated_frequency only.",
        "Exact per-key counts are joined only after selection for benchmark correctness checks and overlap evaluation.",
        "Do not use exact_frequency_validation_only as a sampled selector feature.",
        "",
        "PER DATASET / RATE POOLED SUMMARY",
    ]
    for r in aggregated_rows:
        report.append(
            f"{r['dataset']} rate={r['sample_rate']:.0%}: "
            f"precision={r['mean_seed_precision_from_counts']:.4f}, "
            f"recall={r['mean_seed_recall_from_counts']:.4f}, "
            f"F1={r['mean_seed_f1_from_counts']:.4f}, files={r['seed_files']}"
        )
    report += [
        "",
        "Next: choose a sample rate/seed protocol before running sampled-key strategy benchmarks.",
        "The generated benchmark-compatible lists include exact_frequency solely for the benchmark's input-count validation.",
    ]
    (OUT / "oracle_vs_sampled_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")

    print("========== ORACLE VS SAMPLED ANALYSIS COMPLETE ==========")
    print("Datasets:", len(DATASETS))
    print("Estimate files:", processed_files)
    print("Oracle groups:", sum(len(oracle[d]) for d in DATASETS))
    print("Per-seed comparison rows:", len(candidate_summary))
    print("Sampled candidate rows:", len(candidate_count_rows))
    print("Output:", OUT)
    print("PASS: candidate lists created without using exact counts for selection.")

if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise
