from __future__ import annotations

from hashlib import sha256
from statistics import median
from typing import Iterable, Sequence

COUNT_FIELDS = ("cast_info_rows", "movie_info_rows", "movie_keyword_rows", "movie_companies_rows")


def safe_product(values: Iterable[int]) -> int:
    product = 1
    for value in values:
        value = int(value)
        if value < 0:
            raise ValueError("frequencies must be non-negative")
        product *= value
    return product


def select_stratified_cohorts(rows: Sequence[dict], cohort_size: int = 8,
                              per_key_cap: int = 1_000_000,
                              total_cap: int = 3_000_000,
                              min_ids: int = 3) -> dict[str, list[dict]]:
    """Split a deterministic sample into low/mid/high expansion bands and select safe IDs."""
    if cohort_size < min_ids or per_key_cap <= 0 or total_cap <= 0 or min_ids <= 0:
        raise ValueError("invalid cohort/cap settings")
    normalized = []
    seen = set()
    for source in rows:
        row = dict(source)
        movie_id = str(row.get("movie_id", "")).strip()
        if not movie_id or movie_id in seen:
            continue
        counts = [int(row.get(k, 0)) for k in COUNT_FIELDS]
        if any(v <= 0 for v in counts):
            continue
        est_kw = safe_product(counts[:3])
        est_company = safe_product((counts[0], counts[1], counts[3]))
        est4 = safe_product(counts)
        if est4 > per_key_cap:
            continue
        row.update({
            "movie_id": movie_id,
            "estimated_3way_keyword_rows": est_kw,
            "estimated_3way_company_rows": est_company,
            "estimated_4way_rows": est4,
        })
        normalized.append(row)
        seen.add(movie_id)
    normalized.sort(key=lambda r: (r["estimated_4way_rows"], r["movie_id"]))
    if len(normalized) < min_ids * 3:
        raise ValueError(f"need at least {min_ids * 3} valid sampled movie IDs; found {len(normalized)}")

    n = len(normalized)
    bands = {
        "LOW_EXPANSION": normalized[: n // 3],
        "MID_EXPANSION": normalized[n // 3 : (2 * n) // 3],
        "HIGH_EXPANSION": normalized[(2 * n) // 3 :],
    }
    result: dict[str, list[dict]] = {}
    for band_name, band_rows in bands.items():
        if len(band_rows) < min_ids:
            raise ValueError(f"{band_name} has fewer than {min_ids} candidates")
        # Spread the requested picks across the complete expansion band.
        target = min(cohort_size, len(band_rows))
        if target == 1:
            positions = [0]
        else:
            positions = [round(i * (len(band_rows) - 1) / (target - 1)) for i in range(target)]
        spread = [band_rows[i] for i in positions]
        ordered = spread + [r for r in band_rows if r not in spread]
        selected = []
        total4 = 0
        for row in ordered:
            cost = int(row["estimated_4way_rows"])
            if total4 + cost <= total_cap:
                selected.append(row)
                total4 += cost
            if len(selected) == cohort_size:
                break
        if len(selected) < min_ids:
            raise ValueError(f"{band_name} could not satisfy total cap with {min_ids} IDs")
        result[band_name] = selected

    all_ids = [r["movie_id"] for items in result.values() for r in items]
    if len(all_ids) != len(set(all_ids)):
        raise ValueError("cohort IDs overlap; expected disjoint cohorts")
    return result


def normalize_group_rows(rows) -> list[tuple[str, int]]:
    result = []
    for row in rows:
        key = row[0]
        result.append(("<NULL>" if key is None else str(key), int(row[1])))
    return sorted(result)


def stable_checksum(rows: Sequence[tuple[str, int]]) -> str:
    digest = sha256()
    for key, value in sorted(rows):
        digest.update(f"{key}\t{int(value)}\n".encode("utf-8"))
    return digest.hexdigest()


def validate_elapsed(seconds: float) -> float:
    seconds = float(seconds)
    if not (seconds > 0.0 and seconds < float("inf")):
        raise ValueError(f"elapsed time must be finite and positive, got {seconds}")
    return seconds


def summarize_times(values: Sequence[float]) -> tuple[float, float, float]:
    vals = sorted(validate_elapsed(v) for v in values)
    if not vals:
        raise ValueError("at least one elapsed time is required")
    def percentile(p: float) -> float:
        pos = (len(vals) - 1) * p
        lo = int(pos)
        hi = min(lo + 1, len(vals) - 1)
        frac = pos - lo
        return vals[lo] * (1 - frac) + vals[hi] * frac
    return median(vals), percentile(.25), percentile(.75)


def workload_specs() -> dict[str, tuple[list[str], str]]:
    return {
        "3WAY_INFO_TYPE": (["cast_info", "movie_info", "movie_keyword"], "info_type_id"),
        "3WAY_KEYWORD": (["cast_info", "movie_info", "movie_keyword"], "keyword_id"),
        "3WAY_COMPANY": (["cast_info", "movie_info", "movie_companies"], "company_id"),
        "4WAY_INFO_TYPE": (["cast_info", "movie_info", "movie_keyword", "movie_companies"], "info_type_id"),
        "4WAY_KEYWORD": (["cast_info", "movie_info", "movie_keyword", "movie_companies"], "keyword_id"),
        "4WAY_COMPANY": (["cast_info", "movie_info", "movie_keyword", "movie_companies"], "company_id"),
    }
