#!/usr/bin/env python3
"""Compare completed Oracle and sampled heavy-key strategy benchmarks.

This is an offline analysis: it does not start Spark or modify source results.
It treats EXACT_FREQ_SPLIT_AGG and SAMPLED_ESTIMATE_SPLIT_AGG as distinct
implementations, and reports common-strategy comparisons separately.
"""
from __future__ import annotations

import csv
import json
import math
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[2]
ORACLE_DIR = ROOT / "results" / "per_key_group_benchmark_v1"
SAMPLED_DIR = ROOT / "results" / "sampled_key_benchmark_v1" / "15pct_seed42"
COVERAGE_DIR = ROOT / "results" / "oracle_sampled_v1"
OUTPUT_BASE = ROOT / "results" / "oracle_sampled_strategy_comparison_v1"

ORACLE_SUMMARY = ORACLE_DIR / "per_key_group_strategy_summary.csv"
ORACLE_WINNERS = ORACLE_DIR / "per_key_group_exhaustive_best.csv"
SAMPLED_SUMMARY = SAMPLED_DIR / "sampled_key_benchmark_summary.csv"
SAMPLED_RUNS = SAMPLED_DIR / "sampled_key_benchmark_runs.csv"
SAMPLED_VALIDATION = SAMPLED_DIR / "sampled_key_benchmark_validation.csv"
SAMPLED_WINNERS = SAMPLED_DIR / "sampled_key_exhaustive_best.csv"
SAMPLED_COVERAGE = SAMPLED_DIR / "sampled_key_oracle_coverage.csv"

COMMON = ("NO_CHANGE_SHUFFLE", "BROADCAST_JOIN", "SALTED_AGG_8")
ORACLE_SPLIT = "EXACT_FREQ_SPLIT_AGG"
SAMPLED_SPLIT = "SAMPLED_ESTIMATE_SPLIT_AGG"


def read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    if not path.is_file():
        raise FileNotFoundError(f"Required input is missing: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError(f"CSV has no header: {path}")
        return list(reader.fieldnames), list(reader)


def write_csv(path: Path, rows: list[dict], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def as_float(value: str, label: str) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"Invalid number for {label}: {value!r}")
    if not math.isfinite(result):
        raise ValueError(f"Non-finite number for {label}: {value!r}")
    return result


def key_id(row: dict[str, str]) -> tuple[str, str]:
    return row["dataset"].strip(), str(row["key"]).strip()


def strategy_map(rows: list[dict[str, str]], strategy_field: str, time_field: str,
                 run_count_field: str | None = None) -> dict[tuple[str, str], dict[str, dict]]:
    result: dict[tuple[str, str], dict[str, dict]] = defaultdict(dict)
    for row in rows:
        k = key_id(row)
        strategy = row[strategy_field].strip()
        if strategy in result[k]:
            raise ValueError(f"Duplicate strategy row for {k}, {strategy}")
        t = as_float(row[time_field], f"{time_field}:{k}:{strategy}")
        if t <= 0:
            raise ValueError(f"Non-positive median timing for {k}, {strategy}")
        entry = dict(row)
        entry["_seconds"] = t
        if run_count_field:
            entry["_run_count"] = int(row[run_count_field])
        result[k][strategy] = entry
    return result


def winner_for(rows: dict[str, dict], allowed: tuple[str, ...]) -> tuple[str, float]:
    available = [(s, rows[s]["_seconds"]) for s in allowed if s in rows]
    if len(available) != len(allowed):
        raise ValueError(f"Incomplete strategy set. Needed {allowed}; found {list(rows)}")
    return min(available, key=lambda item: item[1])


def safe_percent(numerator: float, denominator: float) -> float:
    return (numerator / denominator - 1.0) * 100.0 if denominator else 0.0


def main() -> None:
    oracle_summary_fields, oracle_summary_rows = read_csv(ORACLE_SUMMARY)
    _, oracle_winner_rows = read_csv(ORACLE_WINNERS)
    sampled_summary_fields, sampled_summary_rows = read_csv(SAMPLED_SUMMARY)
    _, sampled_run_rows = read_csv(SAMPLED_RUNS)
    _, sampled_validation_rows = read_csv(SAMPLED_VALIDATION)
    _, sampled_winner_rows = read_csv(SAMPLED_WINNERS)
    _, sampled_coverage_rows = read_csv(SAMPLED_COVERAGE)

    # Required schema checks: stop rather than silently guessing columns.
    required_oracle = {"dataset", "key", "strategy", "measured_runs", "median_seconds", "all_runs_correct"}
    required_sampled = {"dataset", "key", "strategy", "sample_rate", "sample_seed", "measured_runs", "median_seconds", "all_runs_correct", "estimated_frequency", "exact_frequency_validation_only"}
    if not required_oracle.issubset(oracle_summary_fields):
        raise ValueError(f"Oracle summary missing columns: {sorted(required_oracle - set(oracle_summary_fields))}")
    if not required_sampled.issubset(sampled_summary_fields):
        raise ValueError(f"Sampled summary missing columns: {sorted(required_sampled - set(sampled_summary_fields))}")

    oracle = strategy_map(oracle_summary_rows, "strategy", "median_seconds", "measured_runs")
    sampled = strategy_map(sampled_summary_rows, "strategy", "median_seconds", "measured_runs")

    oracle_keys = set(oracle)
    sampled_keys = set(sampled)
    if oracle_keys != sampled_keys:
        missing_sampled = sorted(oracle_keys - sampled_keys)
        extra_sampled = sorted(sampled_keys - oracle_keys)
        raise ValueError(f"Oracle/sampled key mismatch. Missing sampled={missing_sampled}; extra sampled={extra_sampled}")

    expected_oracle = set(COMMON) | {ORACLE_SPLIT}
    expected_sampled = set(COMMON) | {SAMPLED_SPLIT}
    for k in sorted(oracle_keys):
        if set(oracle[k]) != expected_oracle:
            raise ValueError(f"Unexpected Oracle strategies for {k}: {sorted(oracle[k])}")
        if set(sampled[k]) != expected_sampled:
            raise ValueError(f"Unexpected sampled strategies for {k}: {sorted(sampled[k])}")
        for s in expected_oracle:
            if oracle[k][s]["_run_count"] != 5 or str(oracle[k][s]["all_runs_correct"]).lower() != "true":
                raise ValueError(f"Oracle run/correctness check failed for {k}, {s}")
        for s in expected_sampled:
            if sampled[k][s]["_run_count"] != 5 or str(sampled[k][s]["all_runs_correct"]).lower() != "true":
                raise ValueError(f"Sampled run/correctness check failed for {k}, {s}")

    # Check raw sample runs and independent validation rows.
    if len(sampled_run_rows) != 624:
        raise ValueError(f"Expected 624 sampled raw run rows, found {len(sampled_run_rows)}")
    measured_rows = [r for r in sampled_run_rows if r.get("run_type") == "MEASURED"]
    warmup_rows = [r for r in sampled_run_rows if r.get("run_type") == "WARMUP"]
    if len(measured_rows) != 520 or len(warmup_rows) != 104:
        raise ValueError(f"Sampled raw run counts incorrect: measured={len(measured_rows)}, warmup={len(warmup_rows)}")
    if len(sampled_validation_rows) != 104:
        raise ValueError(f"Expected 104 sampled validation rows; found {len(sampled_validation_rows)}")
    validation_failures = [r for r in sampled_validation_rows if r.get("validation_status") != "PASS" or int(r.get("correctness_mismatches", "-1")) != 0]
    if validation_failures:
        raise ValueError(f"Sampled validation failures found: {len(validation_failures)}")

    if len(oracle_winner_rows) != len(oracle_keys) or len(sampled_winner_rows) != len(sampled_keys):
        raise ValueError("Exhaustive-winner row counts do not match key count")

    # Coverage check from the fixed sample benchmark.
    if len(sampled_coverage_rows) != 3:
        raise ValueError(f"Expected coverage rows for three datasets, found {len(sampled_coverage_rows)}")
    for row in sampled_coverage_rows:
        for metric in ("precision", "recall", "f1"):
            value = as_float(row[metric], metric)
            if not (0.0 <= value <= 1.0):
                raise ValueError(f"Invalid {metric} in coverage file: {row}")

    # Create a non-overwriting, timestamped output directory.
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out = OUTPUT_BASE / f"run_{stamp}"
    out.mkdir(parents=True, exist_ok=False)

    timing_rows = []
    winner_rows = []
    frequency_rows = []
    per_dataset = defaultdict(list)

    for k in sorted(oracle_keys):
        dataset, key = k
        o = oracle[k]
        s = sampled[k]

        # Shared-strategy comparison is apples-to-apples at the strategy level.
        for strategy in COMMON:
            otime = o[strategy]["_seconds"]
            stime = s[strategy]["_seconds"]
            timing_rows.append({
                "dataset": dataset, "key": key, "strategy": strategy,
                "oracle_median_seconds": otime,
                "sampled_median_seconds": stime,
                "sampled_vs_oracle_runtime_delta_percent": safe_percent(stime, otime),
                "oracle_q1_seconds": o[strategy].get("q1_seconds", ""),
                "oracle_q3_seconds": o[strategy].get("q3_seconds", ""),
                "sampled_q1_seconds": s[strategy].get("q1_seconds", ""),
                "sampled_q3_seconds": s[strategy].get("q3_seconds", ""),
                "comparison_note": "same named strategy; separate benchmark campaigns; descriptive only",
            })

        # Keep split variants separate: distinct frequency source and split-count logic.
        osplit = o[ORACLE_SPLIT]["_seconds"]
        ssplit = s[SAMPLED_SPLIT]["_seconds"]
        timing_rows.append({
            "dataset": dataset, "key": key, "strategy": "SPLIT_VARIANTS_NOT_EQUIVALENT",
            "oracle_median_seconds": osplit,
            "sampled_median_seconds": ssplit,
            "sampled_vs_oracle_runtime_delta_percent": safe_percent(ssplit, osplit),
            "oracle_q1_seconds": o[ORACLE_SPLIT].get("q1_seconds", ""),
            "oracle_q3_seconds": o[ORACLE_SPLIT].get("q3_seconds", ""),
            "sampled_q1_seconds": s[SAMPLED_SPLIT].get("q1_seconds", ""),
            "sampled_q3_seconds": s[SAMPLED_SPLIT].get("q3_seconds", ""),
            "comparison_note": "NOT apples-to-apples: exact-frequency split vs sampled-estimate split; report separately",
        })

        oracle_common_best, oracle_common_time = winner_for(o, COMMON)
        sampled_common_best, sampled_common_time = winner_for(s, COMMON)
        common_agree = oracle_common_best == sampled_common_best
        common_regret_on_oracle = safe_percent(
            o[sampled_common_best]["_seconds"], oracle_common_time
        )

        oracle_full_best = min(o, key=lambda name: o[name]["_seconds"])
        sampled_full_best = min(s, key=lambda name: s[name]["_seconds"])
        oracle_family = "SPLIT" if oracle_full_best == ORACLE_SPLIT else oracle_full_best
        sampled_family = "SPLIT" if sampled_full_best == SAMPLED_SPLIT else sampled_full_best

        # A sampled winner that is a split method is not interchangeable with
        # an Oracle split winner; family agreement is descriptive only.
        exact_method_comparable = not (
            oracle_full_best == ORACLE_SPLIT or sampled_full_best == SAMPLED_SPLIT
        )

        winner_rows.append({
            "dataset": dataset,
            "key": key,
            "oracle_best_full_strategy": oracle_full_best,
            "sampled_best_full_strategy": sampled_full_best,
            "oracle_best_common3_strategy": oracle_common_best,
            "sampled_best_common3_strategy": sampled_common_best,
            "common3_winner_agreement": common_agree,
            "sampled_common3_choice_regret_on_oracle_percent": common_regret_on_oracle,
            "oracle_full_best_seconds": o[oracle_full_best]["_seconds"],
            "sampled_full_best_seconds": s[sampled_full_best]["_seconds"],
            "winner_family_agreement": oracle_family == sampled_family,
            "exact_method_comparison_valid": exact_method_comparable,
            "winner_comparison_note": (
                "exact named-method comparison valid for common strategies"
                if exact_method_comparable else
                "one or both winners are split variants with different frequency inputs; family agreement only"
            ),
        })
        per_dataset[dataset].append(winner_rows[-1])

        sampled_frequency = as_float(s[SAMPLED_SPLIT]["estimated_frequency"], "estimated_frequency")
        exact_frequency = as_float(s[SAMPLED_SPLIT]["exact_frequency_validation_only"], "exact_frequency_validation_only")
        frequency_rows.append({
            "dataset": dataset,
            "key": key,
            "sample_rate": s[SAMPLED_SPLIT].get("sample_rate", "0.15"),
            "sample_seed": s[SAMPLED_SPLIT].get("sample_seed", "42"),
            "sampled_estimated_frequency": sampled_frequency,
            "exact_frequency_validation_only": exact_frequency,
            "absolute_error": abs(sampled_frequency - exact_frequency),
            "absolute_percentage_error": abs(sampled_frequency - exact_frequency) / exact_frequency * 100.0 if exact_frequency else 0.0,
            "selection_leakage_check": "exact frequency used for evaluation only; not sampled selection input",
        })

    # Aggregate descriptive metrics.
    exact_common = sum(r["common3_winner_agreement"] for r in winner_rows)
    family_agreement = sum(r["winner_family_agreement"] for r in winner_rows)
    mean_common_regret = sum(r["sampled_common3_choice_regret_on_oracle_percent"] for r in winner_rows) / len(winner_rows)
    mean_freq_error = sum(r["absolute_percentage_error"] for r in frequency_rows) / len(frequency_rows)
    winner_counts_oracle = Counter(r["oracle_best_full_strategy"] for r in winner_rows)
    winner_counts_sampled = Counter(r["sampled_best_full_strategy"] for r in winner_rows)

    summary_rows = [
        {"metric": "oracle_key_groups", "value": len(oracle_keys), "interpretation": "same 26 keys are present in both benchmark campaigns"},
        {"metric": "shared_strategy_winner_agreement_count", "value": exact_common, "interpretation": "winner agreement restricted to No Change, Broadcast and Salting"},
        {"metric": "shared_strategy_winner_agreement_percent", "value": exact_common / len(winner_rows) * 100.0, "interpretation": "descriptive common-three agreement; not a held-out model accuracy score"},
        {"metric": "mean_sampled_common3_choice_regret_on_oracle_percent", "value": mean_common_regret, "interpretation": "applies sampled common-three choice to Oracle benchmark medians"},
        {"metric": "split_family_winner_agreement_count", "value": family_agreement, "interpretation": "family-level comparison; split implementations are not equivalent"},
        {"metric": "mean_sampled_frequency_absolute_percentage_error", "value": mean_freq_error, "interpretation": "evaluation-only comparison for selected keys"},
        {"metric": "sampled_raw_run_rows", "value": len(sampled_run_rows), "interpretation": "expected 624 including warm-up and measured"},
        {"metric": "sampled_measured_runs", "value": len(measured_rows), "interpretation": "expected 520"},
        {"metric": "sampled_correctness_failures", "value": len(validation_failures), "interpretation": "expected zero"},
        {"metric": "oracle_full_winner_counts", "value": json.dumps(dict(winner_counts_oracle), sort_keys=True), "interpretation": "winner counts from Oracle benchmark"},
        {"metric": "sampled_full_winner_counts", "value": json.dumps(dict(winner_counts_sampled), sort_keys=True), "interpretation": "winner counts from sampled benchmark"},
    ]

    coverage_summary = []
    for row in sampled_coverage_rows:
        coverage_summary.append({
            "dataset": row["dataset"],
            "sample_rate": row["sample_rate"],
            "sample_seed": row["sample_seed"],
            "candidate_count": row["sampled_candidate_count"],
            "oracle_count": row["oracle_heavy_key_count"],
            "precision": row["precision"],
            "recall": row["recall"],
            "f1": row["f1"],
        })

    # Outputs
    write_csv(out / "per_key_strategy_timing_comparison.csv", timing_rows, list(timing_rows[0].keys()))
    write_csv(out / "per_key_winner_comparison.csv", winner_rows, list(winner_rows[0].keys()))
    write_csv(out / "sample_frequency_estimation_error.csv", frequency_rows, list(frequency_rows[0].keys()))
    write_csv(out / "oracle_coverage_summary.csv", coverage_summary, list(coverage_summary[0].keys()))
    write_csv(out / "comparison_summary_metrics.csv", summary_rows, ["metric", "value", "interpretation"])

    report = []
    report.append("BD-03 ORACLE VS SAMPLED STRATEGY COMPARISON")
    report.append(f"Generated UTC: {datetime.now(timezone.utc).isoformat()}")
    report.append(f"Oracle groups: {len(oracle_keys)}")
    report.append(f"Sampled groups: {len(sampled_keys)}")
    report.append(f"Oracle strategy summaries: {len(oracle_summary_rows)}")
    report.append(f"Sampled strategy summaries: {len(sampled_summary_rows)}")
    report.append(f"Sampled raw run rows: {len(sampled_run_rows)} (measured={len(measured_rows)}, warmup={len(warmup_rows)})")
    report.append(f"Sampled validation rows: {len(sampled_validation_rows)}; failures={len(validation_failures)}")
    report.append("")
    report.append("COMMON STRATEGY WINNER COMPARISON (NO CHANGE / BROADCAST / SALTING)")
    report.append(f"Agreement: {exact_common}/{len(winner_rows)} ({exact_common / len(winner_rows) * 100.0:.2f}%)")
    report.append(f"Mean regret when applying sampled common-three winner to Oracle medians: {mean_common_regret:.3f}%")
    report.append("")
    report.append("SPLIT METHOD CAUTION")
    report.append("Oracle EXACT_FREQ_SPLIT_AGG uses exact frequencies.")
    report.append("Sampled SAMPLED_ESTIMATE_SPLIT_AGG uses sampled estimated frequencies.")
    report.append("These are different algorithms/configurations and are not treated as the same strategy for exact timing claims.")
    report.append("")
    report.append("SAMPLED ORACLE COVERAGE")
    for row in coverage_summary:
        report.append(f"{row['dataset']}: precision={float(row['precision']):.4f}, recall={float(row['recall']):.4f}, F1={float(row['f1']):.4f}")
    report.append("")
    report.append("WINNER COUNTS")
    report.append("Oracle: " + json.dumps(dict(winner_counts_oracle), sort_keys=True))
    report.append("Sampled: " + json.dumps(dict(winner_counts_sampled), sort_keys=True))
    report.append("")
    report.append("INTERPRETATION LIMITS")
    report.append("1. This is an offline comparison of two separate benchmark campaigns; it does not rerun Spark.")
    report.append("2. The three common named strategies can be compared descriptively by key and their median times.")
    report.append("3. The two split methods are different: exact-frequency versus sampled-estimate split. Their raw times must be reported separately.")
    report.append("4. The tests use isolated heavy-key microbenchmarks; they do not establish full-query or multiway-join performance.")
    report.append("5. The common-three winner agreement is not the held-out selector accuracy required by the evaluator.")
    report.append("6. Timings are from separate campaigns; timing deltas are descriptive, not causal speedup claims.")
    report.append("")
    report.append("FINAL STATUS: PASS")
    (out / "oracle_sampled_comparison_report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")

    manifest = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "project_root": str(ROOT),
        "oracle_input_directory": str(ORACLE_DIR),
        "sampled_input_directory": str(SAMPLED_DIR),
        "output_directory": str(out),
        "oracle_key_groups": len(oracle_keys),
        "sampled_key_groups": len(sampled_keys),
        "oracle_strategy_rows": len(oracle_summary_rows),
        "sampled_strategy_rows": len(sampled_summary_rows),
        "sampled_raw_run_rows": len(sampled_run_rows),
        "sampled_measured_runs": len(measured_rows),
        "sampled_validation_rows": len(sampled_validation_rows),
        "sampled_validation_failures": len(validation_failures),
        "common_strategy_winner_agreement": exact_common,
        "common_strategy_winner_agreement_percent": exact_common / len(winner_rows) * 100.0,
        "split_methods_treated_as_distinct": True,
        "spark_rerun_performed": False,
        "final_status": "PASS",
    }
    (out / "comparison_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    print("\n========== ORACLE VS SAMPLED COMPARISON COMPLETE ==========")
    print("Oracle key groups:", len(oracle_keys))
    print("Sampled key groups:", len(sampled_keys))
    print("Common-strategy winner agreement:", f"{exact_common}/{len(winner_rows)}", f"({exact_common / len(winner_rows) * 100.0:.2f}%)")
    print("Mean sampled-choice regret on Oracle common strategies:", f"{mean_common_regret:.3f}%")
    print("Mean sampled frequency APE:", f"{mean_freq_error:.3f}%")
    print("Sampled correctness failures:", len(validation_failures))
    print("Output:", out)
    print("PASS: comparison artifacts generated; no Spark jobs launched.")


if __name__ == "__main__":
    main()
