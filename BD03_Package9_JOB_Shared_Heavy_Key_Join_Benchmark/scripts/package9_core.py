"""Small, dependency-free helpers for Package 9."""
from __future__ import annotations

from math import ceil
from typing import Dict, Iterable, List, Sequence, Tuple


def top_rank_count(distinct_keys: int, fraction: float) -> int:
    if distinct_keys < 0:
        raise ValueError("distinct_keys must be non-negative")
    if not 0 < fraction <= 1:
        raise ValueError("fraction must be in (0, 1]")
    return min(distinct_keys, max(1, ceil(distinct_keys * fraction))) if distinct_keys else 0


def safe_pair_product(left_frequency: int, right_frequency: int, cap: int) -> int | None:
    if left_frequency < 0 or right_frequency < 0:
        raise ValueError("frequencies must be non-negative")
    if cap <= 0:
        raise ValueError("cap must be positive")
    product = left_frequency * right_frequency
    return product if product <= cap else None


def rank_overlap_candidates(
    left_counts: Sequence[Tuple[str, int]],
    right_counts: Sequence[Tuple[str, int]],
    fractions: Sequence[float],
    cap: int,
    total_left_distinct: int | None = None,
    total_right_distinct: int | None = None,
) -> List[dict]:
    """Return one best bounded shared key per rank fraction, if any.

    Inputs are sorted by descending frequency with deterministic key tie-break.
    Rank fractions are evaluated cumulatively; a key must be in the top-N list
    on both sides at the same fraction.
    """
    if cap <= 0:
        raise ValueError("cap must be positive")
    if any(v < 0 for _, v in left_counts) or any(v < 0 for _, v in right_counts):
        raise ValueError("frequencies must be non-negative")
    results: List[dict] = []
    left_total = len(left_counts) if total_left_distinct is None else total_left_distinct
    right_total = len(right_counts) if total_right_distinct is None else total_right_distinct
    if left_total < len(left_counts) or right_total < len(right_counts):
        raise ValueError("total distinct counts cannot be smaller than supplied top-count lists")
    for fraction in fractions:
        nl = top_rank_count(left_total, fraction)
        nr = top_rank_count(right_total, fraction)
        if nl > len(left_counts) or nr > len(right_counts):
            raise ValueError("provided frequency lists do not contain the requested rank fraction")
        lmap = dict(left_counts[:nl])
        rmap = dict(right_counts[:nr])
        common = set(lmap).intersection(rmap)
        safe = []
        for key in common:
            product = safe_pair_product(lmap[key], rmap[key], cap)
            if product is not None:
                safe.append((product, key, lmap[key], rmap[key]))
        if safe:
            product, key, lf, rf = sorted(safe, key=lambda x: (-x[0], x[1]))[0]
            results.append({
                "rank_fraction": fraction,
                "left_top_n": nl,
                "right_top_n": nr,
                "shared_rank_heavy_keys": len(common),
                "safe_candidate_count": len(safe),
                "movie_id": key,
                "left_frequency": lf,
                "right_frequency": rf,
                "estimated_join_rows": product,
            })
        else:
            results.append({
                "rank_fraction": fraction,
                "left_top_n": nl,
                "right_top_n": nr,
                "shared_rank_heavy_keys": len(common),
                "safe_candidate_count": 0,
                "movie_id": "",
                "left_frequency": 0,
                "right_frequency": 0,
                "estimated_join_rows": 0,
            })
    return results


def summarize_pairs(rows: Iterable[dict]) -> dict:
    rows = list(rows)
    return {
        "candidate_pairs": len(rows),
        "maximum_estimated_join_rows": max((int(r["estimated_join_rows"]) for r in rows), default=0),
        "all_within_cap": all(bool(r.get("within_cap", False)) for r in rows),
    }
