#!/usr/bin/env python3
"""Dependency-free inferential statistics for BD-03 Package 23."""
from __future__ import annotations
import csv, math, statistics
from collections import defaultdict
from itertools import combinations
from pathlib import Path

STRATEGIES = ["DEFAULT", "AQE", "BROADCAST", "REPARTITION", "SALTED"]


def read_csv(path: Path):
    if not path.is_file():
        raise FileNotFoundError(f"Required CSV not found: {path}")
    with path.open(newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def write_csv(path: Path, rows):
    rows = list(rows)
    if not rows:
        raise ValueError(f"Refusing to write empty CSV: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader(); writer.writerows(rows)


def finite_float(row, key):
    try:
        v = float(row[key])
    except (KeyError, TypeError, ValueError) as e:
        raise ValueError(f"Invalid numeric field {key}: {row.get(key)}") from e
    if not math.isfinite(v):
        raise ValueError(f"Non-finite numeric field {key}: {v}")
    return v


def rankdata(values):
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    ties = []
    i = 0
    while i < len(order):
        j = i + 1
        while j < len(order) and values[order[j]] == values[order[i]]:
            j += 1
        rank = (i + 1 + j) / 2.0
        for pos in range(i, j):
            ranks[order[pos]] = rank
        if j - i > 1:
            ties.append(j - i)
        i = j
    return ranks, ties


def _wilcoxon_exact(differences):
    """Two-sided exact signed-rank p-value via integer subset-sum DP.

    Zero differences are removed. Average ranks are doubled so tied ranks stay
    integer-valued. The exact sign-flip distribution is conditional on the
    observed absolute differences.
    """
    nonzero = [float(x) for x in differences if abs(float(x)) > 1e-15]
    n = len(nonzero)
    if n == 0:
        return {"n_nonzero": 0, "w_plus": 0.0, "w_minus": 0.0,
                "statistic": 0.0, "p_value": 1.0, "rank_biserial": 0.0}
    absvals = [abs(x) for x in nonzero]
    ranks, _ = rankdata(absvals)
    doubled = [int(round(r * 2)) for r in ranks]
    total = sum(doubled)
    wplus2 = sum(r for r, d in zip(doubled, nonzero) if d > 0)
    wminus2 = total - wplus2
    # Number of sign assignments producing each positive-rank sum.
    dp = [0] * (total + 1)
    dp[0] = 1
    reached = 0
    for rank in doubled:
        for s in range(reached, -1, -1):
            if dp[s]:
                dp[s + rank] += dp[s]
        reached += rank
    observed_distance = abs(2 * wplus2 - total)
    extreme = sum(count for s, count in enumerate(dp) if abs(2 * s - total) >= observed_distance)
    p = min(1.0, extreme / float(2 ** n))
    wplus, wminus = wplus2 / 2.0, wminus2 / 2.0
    return {"n_nonzero": n, "w_plus": wplus, "w_minus": wminus,
            "statistic": min(wplus, wminus), "p_value": p,
            "rank_biserial": (wplus - wminus) / (wplus + wminus) if wplus + wminus else 0.0}


def holm_adjust(pvalues):
    m = len(pvalues)
    order = sorted(range(m), key=lambda i: pvalues[i])
    adjusted = [0.0] * m
    running = 0.0
    for rank, idx in enumerate(order):
        val = min(1.0, (m - rank) * pvalues[idx])
        running = max(running, val)
        adjusted[idx] = running
    return adjusted


def _gammaincc(a, x):
    """Regularized upper incomplete gamma Q(a,x), Numerical Recipes form."""
    if a <= 0 or x < 0:
        raise ValueError("Invalid incomplete-gamma arguments")
    if x == 0:
        return 1.0
    gln = math.lgamma(a)
    eps, tiny, itmax = 3e-14, 1e-300, 10000
    if x < a + 1.0:
        ap = a
        summ = term = 1.0 / a
        for _ in range(itmax):
            ap += 1.0
            term *= x / ap
            summ += term
            if abs(term) < abs(summ) * eps:
                break
        p = summ * math.exp(-x + a * math.log(x) - gln)
        return max(0.0, min(1.0, 1.0 - p))
    b = x + 1.0 - a
    c = 1.0 / tiny
    d = 1.0 / max(abs(b), tiny) * (1 if b >= 0 else -1)
    h = d
    for i in range(1, itmax + 1):
        an = -i * (i - a)
        b += 2.0
        d = an * d + b
        if abs(d) < tiny: d = tiny
        c = b + an / c
        if abs(c) < tiny: c = tiny
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            break
    q = math.exp(-x + a * math.log(x) - gln) * h
    return max(0.0, min(1.0, q))


def friedman_test(matrix, strategy_names):
    """Friedman test with tie correction and chi-square approximation."""
    n = len(matrix); k = len(strategy_names)
    if n < 2 or k < 3 or any(len(row) != k for row in matrix):
        raise ValueError("Friedman requires >=2 complete blocks and >=3 strategies")
    rank_sums = [0.0] * k
    tie_term = 0.0
    per_block = []
    for row in matrix:
        ranks, ties = rankdata(row)
        per_block.append(ranks)
        for j, rank in enumerate(ranks): rank_sums[j] += rank
        tie_term += sum(t ** 3 - t for t in ties)
    avg = [v / n for v in rank_sums]
    raw_q = (12.0 / (n * k * (k + 1))) * sum(v * v for v in rank_sums) - 3.0 * n * (k + 1)
    correction = 1.0 - tie_term / (n * (k ** 3 - k))
    statistic = raw_q / correction if correction > 0 else 0.0
    p = _gammaincc((k - 1) / 2.0, statistic / 2.0)
    return {"n_blocks": n, "k_strategies": k, "friedman_chi_square": statistic,
            "degrees_freedom": k - 1, "p_value_chi_square_approx": p,
            "tie_correction": correction, "average_ranks": dict(zip(strategy_names, avg)),
            "block_ranks": per_block}


def nemenyi_pairs(avg_ranks, n_blocks, q_critical=2.728):
    names = list(avg_ranks)
    k = len(names)
    cd = q_critical * math.sqrt(k * (k + 1) / (6.0 * n_blocks))
    out = []
    for a, b in combinations(names, 2):
        diff = abs(avg_ranks[a] - avg_ranks[b])
        out.append({"strategy_a": a, "strategy_b": b,
                    "average_rank_a": avg_ranks[a], "average_rank_b": avg_ranks[b],
                    "absolute_average_rank_difference": diff,
                    "critical_difference": cd,
                    "significant_at_approx_0_05": diff > cd,
                    "q_critical_reference": q_critical,
                    "interpretation": "Approximate Nemenyi critical-difference screen; not an exact adjusted p-value"})
    return out


def validate_package14(summary, runs, medians, correctness):
    errors = []
    if summary.get("status") != "PASS_PACKAGE14_JOB_OPERATOR_COST_TELEMETRY":
        errors.append(f"Package14 status is not PASS: {summary.get('status')}")
    run_measured = [r for r in runs if r.get("run_type") == "MEASURED"]
    keys = {(r.get("workload"), r.get("strategy"), str(r.get("run_number"))) for r in run_measured}
    if len(run_measured) != 450: errors.append(f"Expected 450 measured runs, found {len(run_measured)}")
    if len(medians) != 90: errors.append(f"Expected 90 strategy medians, found {len(medians)}")
    workloads = sorted({r.get("workload") for r in medians})
    if len(workloads) != 18: errors.append(f"Expected 18 workloads, found {len(workloads)}")
    for w in workloads:
        got = {r.get("strategy") for r in medians if r.get("workload") == w}
        if got != set(STRATEGIES): errors.append(f"Strategy matrix incomplete for {w}: {got}")
    for r in medians:
        if int(r.get("measured_runs", 0)) != 5: errors.append(f"Expected 5 repeats in {r.get('workload')}/{r.get('strategy')}")
        if str(r.get("all_correct", "")).lower() != "true": errors.append(f"Incorrect benchmark label: {r.get('workload')}/{r.get('strategy')}")
        if finite_float(r, "median_runtime_seconds") <= 0: errors.append("Non-positive median runtime")
    correct_map = {(r.get("workload"), r.get("strategy")): r for r in correctness}
    if len(correct_map) != 90: errors.append(f"Expected 90 unique correctness rows, found {len(correct_map)}")
    for key, row in correct_map.items():
        if row.get("correctness") != "PASS" or int(row.get("mismatched_groups", -1)) != 0:
            errors.append(f"Correctness mismatch: {key}")
    if len(keys) != 450: errors.append(f"Expected unique measured run IDs, got {len(keys)}")
    return errors


def paired_statistics(medians):
    grouped = defaultdict(dict)
    for r in medians:
        grouped[r["workload"]][r["strategy"]] = finite_float(r, "median_runtime_seconds")
    workloads = sorted(grouped)
    if any(set(grouped[w]) != set(STRATEGIES) for w in workloads):
        raise ValueError("Paired strategy matrix is incomplete")
    matrix = [[grouped[w][s] for s in STRATEGIES] for w in workloads]
    fried = friedman_test(matrix, STRATEGIES)
    comparisons = []
    raw_ps = []
    for a, b in combinations(STRATEGIES, 2):
        diffs = [grouped[w][a] - grouped[w][b] for w in workloads]
        test = _wilcoxon_exact(diffs)
        row = {"strategy_a": a, "strategy_b": b,
               "paired_workloads": len(diffs),
               "median_a_seconds": statistics.median(grouped[w][a] for w in workloads),
               "median_b_seconds": statistics.median(grouped[w][b] for w in workloads),
               "mean_paired_difference_a_minus_b_seconds": statistics.mean(diffs),
               "median_paired_difference_a_minus_b_seconds": statistics.median(diffs),
               "n_nonzero_pairs": test["n_nonzero"], "w_plus": test["w_plus"],
               "w_minus": test["w_minus"], "rank_biserial_effect_a_minus_b": test["rank_biserial"],
               "p_value_exact_two_sided": test["p_value"]}
        comparisons.append(row); raw_ps.append(test["p_value"])
    adjusted = holm_adjust(raw_ps)
    for row, p_adj in zip(comparisons, adjusted):
        row["p_value_holm_adjusted"] = p_adj
        row["significant_holm_0_05"] = p_adj < 0.05
        row["direction_note"] = "Positive A-B means strategy A has higher (slower) runtime than B"
    nemenyi = nemenyi_pairs(fried["average_ranks"], len(workloads))
    rank_rows = []
    for w, ranks in zip(workloads, fried["block_ranks"]):
        for strategy, value, rank in zip(STRATEGIES, matrix[workloads.index(w)], ranks):
            rank_rows.append({"workload": w, "strategy": strategy,
                              "median_runtime_seconds": value, "within_workload_rank": rank})
    repeat_groups = defaultdict(list)
    for r in medians:
        repeat_groups[r["strategy"]].append(finite_float(r, "median_runtime_seconds"))
    repeat_rows = []
    for strategy, vals in sorted(repeat_groups.items()):
        repeat_rows.append({"strategy": strategy, "workloads": len(vals),
                            "median_of_workload_medians_seconds": statistics.median(vals),
                            "q1_workload_medians_seconds": _quantile(vals, .25),
                            "q3_workload_medians_seconds": _quantile(vals, .75),
                            "interpretation": "Between-workload dispersion; not within-run timing noise"})
    return workloads, fried, comparisons, nemenyi, rank_rows, repeat_rows


def _quantile(values, q):
    vals = sorted(float(v) for v in values)
    if not vals: return 0.0
    pos = (len(vals) - 1) * q
    lo = int(math.floor(pos)); hi = int(math.ceil(pos))
    if lo == hi: return vals[lo]
    return vals[lo] * (hi - pos) + vals[hi] * (pos - lo)
