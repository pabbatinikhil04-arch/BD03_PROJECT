"""Pure helpers for the BD-03 AQE skew activation stress test."""
from __future__ import annotations

import hashlib
import json
import statistics
from typing import Iterable, Mapping, Sequence


def output_signature(rows: Iterable[tuple[int, int]]) -> str:
    normalized = sorted((int(k), int(v)) for k, v in rows)
    payload = json.dumps(normalized, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def expected_join_counts(
    hot_key: int,
    hot_left: int,
    hot_right: int,
    light_keys: Sequence[int],
    light_left_per_key: int,
    light_right_per_key: int,
) -> list[tuple[int, int]]:
    values = [(int(hot_key), int(hot_left) * int(hot_right))]
    values.extend(
        (int(key), int(light_left_per_key) * int(light_right_per_key))
        for key in light_keys
    )
    return sorted(values)


def median(values: Iterable[float]) -> float:
    values = [float(v) for v in values]
    if not values:
        raise ValueError("median requires at least one value")
    return float(statistics.median(values))


def quartiles(values: Iterable[float]) -> tuple[float, float]:
    values = sorted(float(v) for v in values)
    if not values:
        raise ValueError("quartiles requires at least one value")
    if len(values) == 1:
        return values[0], values[0]
    # Inclusive interpolation; deterministic and easy to reproduce.
    def q(p: float) -> float:
        pos = (len(values) - 1) * p
        lo = int(pos)
        hi = min(lo + 1, len(values) - 1)
        frac = pos - lo
        return values[lo] * (1 - frac) + values[hi] * frac
    return q(0.25), q(0.75)


def summarize_partition_loads(loads: Sequence[int]) -> dict:
    clean = [int(x) for x in loads]
    if any(x < 0 for x in clean):
        raise ValueError("partition loads cannot be negative")
    nonempty = [x for x in clean if x > 0]
    if not nonempty:
        return {
            "partition_count": len(clean), "nonempty_partitions": 0,
            "min_nonempty": 0, "median_nonempty": 0.0,
            "mean_nonempty": 0.0, "max_nonempty": 0,
            "max_to_median_nonempty": 0.0,
        }
    med = float(statistics.median(nonempty))
    return {
        "partition_count": len(clean), "nonempty_partitions": len(nonempty),
        "min_nonempty": min(nonempty), "median_nonempty": med,
        "mean_nonempty": statistics.mean(nonempty), "max_nonempty": max(nonempty),
        "max_to_median_nonempty": max(nonempty) / med if med else 0.0,
    }


def plan_features(plan: str) -> dict[str, bool]:
    p = (plan or "").lower()
    return {
        "has_adaptive_plan": "adaptivesparkplan" in p,
        "has_sort_merge_join": "sortmergejoin" in p,
        "has_broadcast_hash_join": "broadcasthashjoin" in p,
        "has_aqe_shuffle_read": "aqeshuffleread" in p,
        "has_skew_reader_marker": (
            "skew" in p and ("aqeshuffleread" in p or "partialreducerpartitionspec" in p)
        ),
        "has_partial_reducer_partition_spec": "partialreducerpartitionspec" in p,
    }


def strategies() -> list[dict]:
    return [
        {
            "name": "AQE_SKEW_ON", "adaptive": True, "skew": True,
            "coalesce": False, "broadcast_threshold": -1,
            "skew_threshold": "16KB", "skew_factor": 2.0,
            "advisory_partition_size": "16KB",
            "description": "AQE on, skew join on, broadcast and coalescing disabled; deliberately sensitive diagnostic thresholds",
        },
        {
            "name": "AQE_SKEW_OFF", "adaptive": True, "skew": False,
            "coalesce": False, "broadcast_threshold": -1,
            "skew_threshold": "16KB", "skew_factor": 2.0,
            "advisory_partition_size": "16KB",
            "description": "AQE on, skew join off, broadcast and coalescing disabled",
        },
        {
            "name": "STATIC_SORTMERGE", "adaptive": False, "skew": False,
            "coalesce": False, "broadcast_threshold": -1,
            "skew_threshold": "16KB", "skew_factor": 2.0,
            "advisory_partition_size": "16KB",
            "description": "AQE off with broadcast disabled; static sort-merge baseline",
        },
    ]
