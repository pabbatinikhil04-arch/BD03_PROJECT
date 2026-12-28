"""Pure-Python helpers for BD-03 Package 7; no Spark dependency."""
from __future__ import annotations

import itertools
import math
from typing import Iterable, Sequence


def top_key_count(distinct_count: int, fraction: float, cap: int = 5000) -> int:
    if distinct_count < 0:
        raise ValueError("distinct_count must be non-negative")
    if not (0 < fraction <= 1):
        raise ValueError("fraction must be in (0, 1]")
    if cap < 1:
        raise ValueError("cap must be positive")
    if distinct_count == 0:
        return 0
    return min(cap, max(1, math.ceil(distinct_count * fraction)))


def detection_scores(sampled: Iterable[str], oracle: Iterable[str]) -> dict[str, float | int]:
    sampled_set, oracle_set = set(sampled), set(oracle)
    tp = len(sampled_set & oracle_set)
    precision = tp / len(sampled_set) if sampled_set else 0.0
    recall = tp / len(oracle_set) if oracle_set else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"true_positive": tp, "sampled_count": len(sampled_set),
            "oracle_count": len(oracle_set), "precision": precision,
            "recall": recall, "f1": f1}


def merge_salted_counts(partials: Iterable[tuple[str, int]]) -> dict[str, int]:
    merged: dict[str, int] = {}
    for key, count in partials:
        if count < 0:
            raise ValueError("partial counts must be non-negative")
        merged[str(key)] = merged.get(str(key), 0) + int(count)
    return merged


def wilcoxon_signed_rank_exact(a: Sequence[float], b: Sequence[float]) -> dict[str, float | int]:
    """Two-sided exact signed-rank test, suitable for the package's five paired runs.

    Average ranks are assigned to ties. Zero differences are discarded. The exact
    permutation distribution is enumerated, so this avoids a normal approximation.
    """
    if len(a) != len(b) or not a:
        raise ValueError("paired samples must have equal non-zero lengths")
    diffs = [float(x) - float(y) for x, y in zip(a, b)]
    nonzero = [(abs(d), 1 if d > 0 else -1) for d in diffs if d != 0]
    n = len(nonzero)
    if n == 0:
        return {"n_nonzero": 0, "w_plus": 0.0, "w_minus": 0.0, "p_value": 1.0}

    order = sorted(range(n), key=lambda i: nonzero[i][0])
    ranks = [0.0] * n
    pos = 0
    while pos < n:
        end = pos + 1
        while end < n and nonzero[order[end]][0] == nonzero[order[pos]][0]:
            end += 1
        # 1-indexed average rank for tied absolute differences.
        avg_rank = ((pos + 1) + end) / 2.0
        for j in range(pos, end):
            ranks[order[j]] = avg_rank
        pos = end

    w_plus = sum(ranks[i] for i, (_, sign) in enumerate(nonzero) if sign > 0)
    total_rank = sum(ranks)
    w_minus = total_rank - w_plus
    observed_distance = abs(w_plus - total_rank / 2.0)

    extreme = 0
    total = 1 << n
    for mask in range(total):
        trial = sum(ranks[i] for i in range(n) if mask & (1 << i))
        if abs(trial - total_rank / 2.0) >= observed_distance - 1e-12:
            extreme += 1
    p_value = min(1.0, extreme / total)
    return {"n_nonzero": n, "w_plus": w_plus, "w_minus": w_minus, "p_value": p_value}


def holm_adjust(p_values: Sequence[float]) -> list[float]:
    if any((p < 0 or p > 1 or not math.isfinite(p)) for p in p_values):
        raise ValueError("p-values must be finite and within [0, 1]")
    m = len(p_values)
    order = sorted(range(m), key=lambda i: p_values[i])
    adjusted = [0.0] * m
    running = 0.0
    for rank, idx in enumerate(order):
        candidate = min(1.0, (m - rank) * p_values[idx])
        running = max(running, candidate)
        adjusted[idx] = running
    return adjusted
