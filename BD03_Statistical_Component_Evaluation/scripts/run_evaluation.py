#!/usr/bin/env python3
import csv
import json
import math
import statistics
from collections import defaultdict
from pathlib import Path
from itertools import combinations

ROOT = Path.cwd()
ORACLE_FILE = ROOT / "results/per_key_group_benchmark_v1/per_key_group_strategy_summary.csv"
SAMPLED_FILE = ROOT / "results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_summary.csv"
EVENT_FILE = ROOT / "results/per_key_group_benchmark_v1/event_extraction_v1/per_key_group_event_metrics.csv"
OUT = ROOT / "results/statistical_component_evaluation_v1"

ORACLE_STRATEGIES = ["NO_CHANGE_SHUFFLE", "BROADCAST_JOIN", "SALTED_AGG_8", "EXACT_FREQ_SPLIT_AGG"]
SAMPLED_STRATEGIES = ["NO_CHANGE_SHUFFLE", "BROADCAST_JOIN", "SALTED_AGG_8", "SAMPLED_ESTIMATE_SPLIT_AGG"]
COMMON = ["NO_CHANGE_SHUFFLE", "BROADCAST_JOIN", "SALTED_AGG_8"]


def read_csv(path):
    if not path.exists():
        raise FileNotFoundError(f"Required input missing: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            raise ValueError(f"Missing CSV header: {path}")
        return list(reader), list(reader.fieldnames)


def write_csv(path, rows, columns=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if columns is None:
        columns = list(rows[0].keys()) if rows else []
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns)
        w.writeheader()
        w.writerows(rows)


def num(row, col, default=None):
    if col not in row or row[col] in (None, ""):
        if default is not None:
            return default
        raise ValueError(f"Missing numeric value {col}: {row}")
    x = float(row[col])
    if not math.isfinite(x):
        raise ValueError(f"Invalid numeric value {col}: {row[col]}")
    return x


def rankdata(values):
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    tie_sum = 0.0
    while i < len(order):
        j = i + 1
        while j < len(order) and values[order[j]] == values[order[i]]:
            j += 1
        avg = ((i + 1) + j) / 2.0
        for z in range(i, j):
            ranks[order[z]] = avg
        t = j - i
        tie_sum += t**3 - t
        i = j
    return ranks, tie_sum


def spearman(a, b):
    if len(a) < 2:
        return float("nan")
    ra, _ = rankdata(a)
    rb, _ = rankdata(b)
    ma, mb = statistics.mean(ra), statistics.mean(rb)
    va = sum((x-ma)**2 for x in ra)
    vb = sum((x-mb)**2 for x in rb)
    if va == 0 or vb == 0:
        return float("nan")
    return sum((x-ma)*(y-mb) for x, y in zip(ra, rb)) / math.sqrt(va*vb)


def wilcoxon_exact(x, y):
    diffs = [a-b for a, b in zip(x, y) if abs(a-b) > 1e-15]
    n = len(diffs)
    if n == 0:
        return {"n_nonzero": 0, "w_plus": 0.0, "w_minus": 0.0, "p_two_sided_exact": 1.0}
    absvals = [abs(d) for d in diffs]
    ranks, _ = rankdata(absvals)
    # Doubled average ranks are integers even when there are ties.
    r2 = [int(round(2*r)) for r in ranks]
    observed_plus = sum(r for r, d in zip(r2, diffs) if d > 0)
    total = sum(r2)
    # DP counts all 2^n random sign assignments.
    dp = [0] * (total + 1)
    dp[0] = 1
    reachable = 0
    for r in r2:
        for s in range(reachable, -1, -1):
            if dp[s]:
                dp[s+r] += dp[s]
        reachable += r
    extreme = min(observed_plus, total-observed_plus)
    tail = sum(dp[s] for s in range(total+1) if min(s, total-s) <= extreme)
    p = min(1.0, tail / float(2**n))
    return {
        "n_nonzero": n,
        "w_plus": observed_plus / 2.0,
        "w_minus": (total-observed_plus) / 2.0,
        "p_two_sided_exact": p,
    }


def holm_adjust(pvals):
    m = len(pvals)
    order = sorted(range(m), key=lambda i: pvals[i])
    adjusted = [0.0] * m
    running = 0.0
    for rank, idx in enumerate(order):
        val = min(1.0, (m-rank) * pvals[idx])
        running = max(running, val)
        adjusted[idx] = running
    return adjusted


def gammaincc(a, x):
    """Regularized upper incomplete gamma; Numerical Recipes series/CF."""
    if x < 0 or a <= 0:
        raise ValueError("gammaincc domain error")
    if x == 0:
        return 1.0
    gln = math.lgamma(a)
    eps, tiny, maxit = 1e-14, 1e-300, 10000
    if x < a + 1.0:
        ap = a
        summ = term = 1.0/a
        for _ in range(maxit):
            ap += 1.0
            term *= x/ap
            summ += term
            if abs(term) < abs(summ)*eps:
                break
        p = summ * math.exp(-x + a*math.log(x) - gln)
        return max(0.0, min(1.0, 1.0-p))
    b = x + 1.0 - a
    c = 1.0/tiny
    d = 1.0/max(b, tiny)
    h = d
    for i in range(1, maxit+1):
        an = -i*(i-a)
        b += 2.0
        d = an*d + b
        if abs(d) < tiny: d = tiny
        c = b + an/c
        if abs(c) < tiny: c = tiny
        d = 1.0/d
        delta = d*c
        h *= delta
        if abs(delta-1.0) < eps:
            break
    q = math.exp(-x + a*math.log(x) - gln) * h
    return max(0.0, min(1.0, q))


def friedman(rows_by_block, strategies):
    n = len(rows_by_block)
    k = len(strategies)
    if n < 2 or k < 2:
        return None
    rank_sums = {s: 0.0 for s in strategies}
    tie_total = 0.0
    for values in rows_by_block:
        vals = [values[s] for s in strategies]
        ranks, ties = rankdata(vals)
        tie_total += ties
        for s, r in zip(strategies, ranks):
            rank_sums[s] += r
    q0 = (12.0/(n*k*(k+1))) * sum(v*v for v in rank_sums.values()) - 3*n*(k+1)
    tie_den = n*(k**3-k)
    correction = 1.0 - tie_total/tie_den if tie_den else 1.0
    q = q0/correction if correction > 0 else 0.0
    p = gammaincc((k-1)/2.0, q/2.0)
    avg = {s: rank_sums[s]/n for s in strategies}
    qcrit = {3: 3.314, 4: 3.633}.get(k, 3.633)
    cd = qcrit * math.sqrt(k*(k+1)/(6.0*n))
    pairs = []
    for a, b in combinations(strategies, 2):
        diff = abs(avg[a]-avg[b])
        pairs.append({"strategy_a": a, "strategy_b": b,
                      "absolute_average_rank_difference": diff,
                      "nemenyi_critical_difference": cd,
                      "nemenyi_significant_approx": diff > cd})
    return {
        "n_blocks": n, "strategies": k, "friedman_chi_square": q,
        "df": k-1, "friedman_p_value_chi_square_approx": p,
        "kendall_w": q/(n*(k-1)) if n*(k-1) else 0.0,
        "tie_correction": correction,
        "average_ranks": avg, "nemenyi_cd": cd,
        "nemenyi_pairs": pairs,
    }


def load_summary(path, expected_strategies, label):
    rows, cols = read_csv(path)
    required = {"dataset", "key", "strategy", "measured_runs", "median_seconds", "all_runs_correct"}
    if not required.issubset(cols):
        raise ValueError(f"{label} summary missing columns: {sorted(required-set(cols))}")
    out = {}
    for r in rows:
        key = (r["dataset"].strip(), r["key"].strip())
        s = r["strategy"].strip()
        if s not in expected_strategies:
            raise ValueError(f"Unexpected {label} strategy: {s}")
        if key+(s,) in out:
            raise ValueError(f"Duplicate {label} row: {key}, {s}")
        if int(r["measured_runs"]) != 5:
            raise ValueError(f"Expected 5 measured runs in {label}: {key}, {s}")
        if str(r["all_runs_correct"]).lower() != "true":
            raise ValueError(f"Correctness flag not true in {label}: {key}, {s}")
        out[key+(s,)] = {
            "median_seconds": num(r, "median_seconds"),
            "q1_seconds": num(r, "q1_seconds"),
            "q3_seconds": num(r, "q3_seconds"),
        }
    keys = sorted({(k[0], k[1]) for k in out})
    expected_rows = len(keys)*len(expected_strategies)
    if len(out) != expected_rows:
        raise ValueError(f"{label}: expected {expected_rows} complete key-strategy rows, found {len(out)}")
    if len(keys) != 26:
        raise ValueError(f"{label}: expected 26 keys, found {len(keys)}")
    return out, keys


def campaign_analysis(name, records, keys, strategies, output_rows, pair_rows, friedman_rows):
    # Descriptive stats across key-level medians.
    for s in strategies:
        vals = [records[(d,k,s)]["median_seconds"] for d,k in keys]
        output_rows.append({
            "campaign": name, "strategy": s, "key_groups": len(vals),
            "median_of_key_medians_seconds": statistics.median(vals),
            "q1_of_key_medians_seconds": statistics.quantiles(vals, n=4, method="inclusive")[0],
            "q3_of_key_medians_seconds": statistics.quantiles(vals, n=4, method="inclusive")[2],
            "min_key_median_seconds": min(vals), "max_key_median_seconds": max(vals),
        })
    raw_pair_results = []
    for a,b in combinations(strategies,2):
        x = [records[(d,k,a)]["median_seconds"] for d,k in keys]
        y = [records[(d,k,b)]["median_seconds"] for d,k in keys]
        test = wilcoxon_exact(x,y)
        med_diff = statistics.median([u-v for u,v in zip(x,y)])
        raw_pair_results.append((a,b,test,med_diff))
    adjusted = holm_adjust([x[2]["p_two_sided_exact"] for x in raw_pair_results])
    for (a,b,test,med_diff), p_adj in zip(raw_pair_results, adjusted):
        pair_rows.append({
            "campaign": name, "strategy_a": a, "strategy_b": b,
            "paired_key_groups": len(keys), "nonzero_pairs": test["n_nonzero"],
            "w_plus": test["w_plus"], "w_minus": test["w_minus"],
            "median_paired_difference_a_minus_b_seconds": med_diff,
            "wilcoxon_exact_two_sided_p": test["p_two_sided_exact"],
            "holm_adjusted_p": p_adj,
            "significant_holm_0_05": p_adj < 0.05,
        })
    # Pooled Friedman and per-dataset Friedman.
    blocks = [{s: records[(d,k,s)]["median_seconds"] for s in strategies} for d,k in keys]
    f = friedman(blocks, strategies)
    friedman_rows.append(friedman_record(name, "ALL_DATASETS", f))
    for dataset in sorted({d for d,k in keys}):
        dkeys = [(d,k) for d,k in keys if d == dataset]
        fb = [{s: records[(d,k,s)]["median_seconds"] for s in strategies} for d,k in dkeys]
        fd = friedman(fb, strategies)
        friedman_rows.append(friedman_record(name, dataset, fd))


def friedman_record(campaign, subset, result):
    return {
        "campaign": campaign, "subset": subset,
        "n_blocks": result["n_blocks"], "strategies": result["strategies"],
        "friedman_chi_square": result["friedman_chi_square"],
        "df": result["df"], "friedman_p_value_chi_square_approx": result["friedman_p_value_chi_square_approx"],
        "kendall_w": result["kendall_w"], "tie_correction": result["tie_correction"],
        "average_ranks": json.dumps(result["average_ranks"], sort_keys=True),
        "nemenyi_critical_difference": result["nemenyi_cd"],
        "nemenyi_pair_results": json.dumps(result["nemenyi_pairs"], sort_keys=True),
    }


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    oracle, oracle_keys = load_summary(ORACLE_FILE, ORACLE_STRATEGIES, "Oracle")
    sampled, sampled_keys = load_summary(SAMPLED_FILE, SAMPLED_STRATEGIES, "Sampled")
    if oracle_keys != sampled_keys:
        raise ValueError("Oracle and sampled key sets do not match exactly")

    desc, pairs, friedman_rows = [], [], []
    campaign_analysis("ORACLE", oracle, oracle_keys, ORACLE_STRATEGIES, desc, pairs, friedman_rows)
    campaign_analysis("SAMPLED_15PCT_SEED42", sampled, sampled_keys, SAMPLED_STRATEGIES, desc, pairs, friedman_rows)
    write_csv(OUT/"strategy_descriptive_summary.csv", desc)
    write_csv(OUT/"wilcoxon_paired_comparisons_holm.csv", pairs)
    write_csv(OUT/"friedman_nemenyi_results.csv", friedman_rows)

    # Common-three comparison: descriptive only because campaigns ran separately.
    common_rows = []
    agreements = 0
    regrets = []
    for d,k in oracle_keys:
        o_best = min(COMMON, key=lambda s: oracle[(d,k,s)]["median_seconds"])
        s_best = min(COMMON, key=lambda s: sampled[(d,k,s)]["median_seconds"])
        o_time = oracle[(d,k,o_best)]["median_seconds"]
        sampled_choice_on_oracle = oracle[(d,k,s_best)]["median_seconds"]
        regret = (sampled_choice_on_oracle/o_time-1.0)*100.0
        agrees = o_best == s_best
        agreements += int(agrees)
        regrets.append(regret)
        common_rows.append({
            "dataset": d, "key": k,
            "oracle_common_three_best": o_best,
            "sampled_common_three_best": s_best,
            "winner_agreement": agrees,
            "oracle_best_median_seconds": o_time,
            "sampled_choice_oracle_median_seconds": sampled_choice_on_oracle,
            "descriptive_oracle_regret_percent": regret,
            "comparison_note": "separate campaigns; descriptive, not causal",
        })
    write_csv(OUT/"common_three_winner_transfer.csv", common_rows)

    # Separate split-method report: intentionally not compared as identical treatments.
    split_rows = []
    for d,k in oracle_keys:
        split_rows.append({
            "dataset": d, "key": k,
            "oracle_exact_frequency_split_median_seconds": oracle[(d,k,"EXACT_FREQ_SPLIT_AGG")]["median_seconds"],
            "sampled_estimate_split_median_seconds": sampled[(d,k,"SAMPLED_ESTIMATE_SPLIT_AGG")]["median_seconds"],
            "method_note": "different frequency inputs/algorithms; do not interpret as a controlled paired strategy effect",
        })
    write_csv(OUT/"split_method_separate_results.csv", split_rows)

    # Event metrics -> observed component profiles. No event metrics are used as predictors.
    event_rows, event_cols = read_csv(EVENT_FILE)
    required_event = {"dataset","key","strategy","run_type","job_group_id","metric_status"}
    if not required_event.issubset(event_cols):
        raise ValueError(f"Event metrics file missing columns: {sorted(required_event-set(event_cols))}")
    component_fields = [
        "stage_count","successful_task_count","median_task_duration_ms",
        "max_task_duration_ms","max_stage_max_median_ratio",
        "executor_run_time_ms","executor_cpu_time_ns","jvm_gc_time_ms",
        "shuffle_read_bytes","shuffle_write_bytes","shuffle_records_read",
        "shuffle_records_written","memory_bytes_spilled","disk_bytes_spilled",
        "max_peak_execution_memory_bytes","input_bytes","output_bytes"
    ]
    available = [c for c in component_fields if c in event_cols]
    ev = defaultdict(lambda: defaultdict(list))
    for r in event_rows:
        if r.get("run_type", "").upper() != "MEASURED":
            continue
        if r.get("metric_status", "PASS") != "PASS":
            continue
        key = (r["dataset"], r["key"], r["strategy"])
        for c in available:
            try:
                ev[key][c].append(float(r.get(c) or 0))
            except ValueError:
                pass
    oracle_runtime_map = {(d,k,s): v["median_seconds"] for (d,k,s),v in oracle.items()}
    component_out = []
    for key, fields in sorted(ev.items()):
        d,k,s = key
        row = {"dataset":d,"key":k,"strategy":s,
               "median_elapsed_seconds_oracle_campaign":oracle_runtime_map.get(key, ""),
               "measured_event_runs":len(fields.get("executor_run_time_ms", []))}
        for c, vals in fields.items():
            row["median_"+c] = statistics.median(vals) if vals else 0
        component_out.append(row)
    write_csv(OUT/"observed_cost_component_profiles.csv", component_out)

    corr_rows = []
    for field in available:
        xs, ys = [], []
        for row in component_out:
            col = "median_"+field
            if row.get("median_elapsed_seconds_oracle_campaign", "") != "" and col in row:
                xs.append(float(row[col]))
                ys.append(float(row["median_elapsed_seconds_oracle_campaign"]))
        rho = spearman(xs,ys) if len(xs) >= 3 else float("nan")
        corr_rows.append({"observed_component":field,"paired_key_strategy_rows":len(xs),
                          "spearman_with_oracle_median_runtime":rho,
                          "interpretation":"descriptive post-execution association; not a pre-execution predictor"})
    write_csv(OUT/"observed_component_runtime_associations.csv", corr_rows)

    # Sanity counts.
    if len(oracle) != 104 or len(sampled) != 104 or len(common_rows) != 26:
        raise RuntimeError("Expected exactly 104 Oracle, 104 sampled, and 26 common-key rows")
    if len(component_out) != 104:
        raise RuntimeError(f"Expected 104 observed component profiles, found {len(component_out)}")

    report = []
    report.append("BD-03 STATISTICAL AND COST-COMPONENT EVALUATION")
    report.append("Campaigns are analyzed separately; no Spark jobs were run.")
    report.append(f"Oracle key-strategy summaries: {len(oracle)}")
    report.append(f"Sampled key-strategy summaries: {len(sampled)}")
    report.append(f"Oracle event component profiles: {len(component_out)}")
    report.append("")
    report.append("COMMON THREE STRATEGY TRANSFER (DESCRIPTIVE)")
    report.append(f"Winner agreement: {agreements}/{len(common_rows)} ({agreements/len(common_rows)*100:.2f}%)")
    report.append(f"Mean regret on Oracle medians: {statistics.mean(regrets):.3f}%")
    report.append("Separate campaigns: not causal speedup evidence.")
    report.append("")
    report.append("FRIEDMAN TESTS")
    for r in friedman_rows:
        report.append(f"{r['campaign']} / {r['subset']}: chi2={r['friedman_chi_square']:.5f}, df={r['df']}, p~={r['friedman_p_value_chi_square_approx']:.6g}, Kendall W={r['kendall_w']:.4f}")
    report.append("")
    report.append("WILCOXON")
    report.append("See wilcoxon_paired_comparisons_holm.csv for exact two-sided p-values and Holm-adjusted values.")
    report.append("")
    report.append("LIMITATIONS")
    report.append("1. Blocks are isolated Oracle heavy-key microbenchmarks from only three Zipf datasets.")
    report.append("2. Per-key records within a dataset are not equivalent to independent real-world workloads.")
    report.append("3. Oracle and sampled campaigns were executed separately; cross-campaign deltas are descriptive.")
    report.append("4. Exact-frequency split and sampled-estimate split are different methods and are reported separately.")
    report.append("5. Event CPU/shuffle/imbalance metrics are observed after execution; correlations are diagnostics, not pre-execution features.")
    report.append("6. This package does not claim to complete the cost-term ablation or implement a Catalyst rule.")
    report.append("7. Obtain guide approval for reduced SF1/single-machine scope if SF5-SF10 or multi-node access is unavailable.")
    report.append("")
    report.append("FINAL STATUS: PASS - INPUTS VALIDATED AND STATISTICAL OUTPUTS GENERATED")
    (OUT/"statistical_evaluation_report.txt").write_text("\n".join(report)+"\n", encoding="utf-8")

    manifest = {
        "oracle_summaries":len(oracle), "sampled_summaries":len(sampled),
        "key_groups":len(oracle_keys), "oracle_event_component_profiles":len(component_out),
        "common_three_winner_agreement":agreements/len(common_rows),
        "mean_descriptive_oracle_regret_percent":statistics.mean(regrets),
        "output_directory":str(OUT), "final_status":"PASS",
        "notes":["Separate campaign analysis", "No Spark rerun", "Observed components are diagnostic only"]
    }
    (OUT/"statistical_evaluation_manifest.json").write_text(json.dumps(manifest,indent=2)+"\n",encoding="utf-8")

    print("\n========== STATISTICAL EVALUATION COMPLETE ==========")
    print("Oracle summaries:", len(oracle))
    print("Sampled summaries:", len(sampled))
    print("Common-three winner agreement:", f"{agreements}/{len(common_rows)} ({agreements/len(common_rows)*100:.2f}%)")
    print("Mean descriptive regret:", f"{statistics.mean(regrets):.3f}%")
    print("Observed component profiles:", len(component_out))
    print("Outputs:", OUT)
    print("PASS: statistical outputs generated; read report and CSVs before making significance claims.")


if __name__ == "__main__":
    main()
