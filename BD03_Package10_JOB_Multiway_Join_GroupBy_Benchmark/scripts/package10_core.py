from __future__ import annotations

from statistics import median
from typing import Iterable, Sequence


def safe_product(values: Iterable[int], cap: int | None = None) -> int:
    product = 1
    for value in values:
        value = int(value)
        if value < 0:
            raise ValueError("frequencies must be non-negative")
        product *= value
        if cap is not None and product > cap:
            return product
    return product


def select_safe_ids(rows: Sequence[dict], max_ids: int = 10,
                    per_key_cap: int = 1_000_000,
                    total_cap: int = 3_000_000) -> list[dict]:
    """Greedily select lowest-cardinality IDs while respecting per-key and total caps."""
    if max_ids <= 0 or per_key_cap <= 0 or total_cap <= 0:
        raise ValueError("selection limits must be positive")
    normalized = []
    for row in rows:
        counts = [int(row[k]) for k in ("cast_info_rows", "movie_info_rows",
                                        "movie_keyword_rows", "movie_companies_rows")]
        if any(v <= 0 for v in counts):
            continue
        est3 = safe_product(counts[:3])
        est4 = safe_product(counts)
        if est4 <= per_key_cap:
            normalized.append({**row, "estimated_3way_rows": est3,
                                "estimated_4way_rows": est4})
    normalized.sort(key=lambda r: (r["estimated_4way_rows"], str(r["movie_id"])))
    selected = []
    total3 = 0
    total4 = 0
    for row in normalized:
        if len(selected) >= max_ids:
            break
        if total4 + row["estimated_4way_rows"] > total_cap:
            continue
        selected.append(row)
        total3 += row["estimated_3way_rows"]
        total4 += row["estimated_4way_rows"]
    return selected


def normalize_group_rows(rows) -> list[tuple[str, int]]:
    normalized = []
    for row in rows:
        key = row[0]
        normalized.append(("<NULL>" if key is None else str(key), int(row[1])))
    return sorted(normalized)


def stable_checksum(rows: Sequence[tuple[str, int]]) -> str:
    import hashlib
    digest = hashlib.sha256()
    for key, count in sorted(rows):
        digest.update(f"{key}\t{int(count)}\n".encode("utf-8"))
    return digest.hexdigest()


def validate_elapsed(seconds: float) -> float:
    seconds = float(seconds)
    if seconds <= 0:
        raise ValueError(f"elapsed time must be positive, got {seconds}")
    return seconds


def summarize_times(values: Sequence[float]) -> tuple[float, float, float]:
    vals = sorted(validate_elapsed(v) for v in values)
    if not vals:
        raise ValueError("at least one elapsed time is required")
    if len(vals) == 1:
        return vals[0], vals[0], vals[0]
    # Inclusive quartiles without adding dependencies.
    def percentile(p: float) -> float:
        pos = (len(vals) - 1) * p
        lo = int(pos)
        hi = min(lo + 1, len(vals) - 1)
        frac = pos - lo
        return vals[lo] * (1 - frac) + vals[hi] * frac
    return median(vals), percentile(0.25), percentile(0.75)
