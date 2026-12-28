"""Pure-Python helpers for BD-03 Package 18."""
from __future__ import annotations

import hashlib
import json
import statistics
from typing import Iterable, Mapping


def output_signature(rows: Iterable[tuple[int, int]]) -> str:
    normalized = sorted((int(k), int(v)) for k, v in rows)
    payload = json.dumps(normalized, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def median(values: Iterable[float]) -> float:
    vals = [float(v) for v in values]
    if not vals:
        raise ValueError("median requires at least one value")
    return float(statistics.median(vals))


def plan_features(plan: str) -> dict[str, bool]:
    p = (plan or "").lower()
    return {
        "has_adaptive_plan": "adaptiveSparkPlan".lower() in p,
        "has_broadcast_hash_join": "broadcasthashjoin" in p,
        "has_sort_merge_join": "sortmergejoin" in p,
        "has_shuffled_hash_join": "shuffledhashjoin" in p,
        "has_coalesced_shuffle_reader": "coalesced" in p and "aqeshuffleread" in p,
        "has_skew_partition_reader": "skew" in p and ("aqeshuffleread" in p or "skewjoin" in p),
    }


def check_signature(reference: str, candidate: str) -> bool:
    return bool(reference) and reference == candidate


def strategy_specs() -> list[dict]:
    return [
        {"name": "AQE_DEFAULT", "adaptive": True, "skew": True, "coalesce": True,
         "broadcast_threshold": "default", "skew_threshold": "default", "skew_factor": "default",
         "advisory_partition_size": "default", "description": "Spark AQE defaults"},
        {"name": "AQE_SKEW_OFF", "adaptive": True, "skew": False, "coalesce": True,
         "broadcast_threshold": "default", "skew_threshold": "default", "skew_factor": "default",
         "advisory_partition_size": "default", "description": "AQE with skew optimization disabled"},
        {"name": "AQE_COALESCE_OFF", "adaptive": True, "skew": True, "coalesce": False,
         "broadcast_threshold": "default", "skew_threshold": "default", "skew_factor": "default",
         "advisory_partition_size": "default", "description": "AQE with shuffle coalescing disabled"},
        {"name": "AQE_BROADCAST_OFF", "adaptive": True, "skew": True, "coalesce": True,
         "broadcast_threshold": "-1", "skew_threshold": "default", "skew_factor": "default",
         "advisory_partition_size": "default", "description": "AQE with broadcast joins disabled"},
        {"name": "AQE_SORTMERGE_SKEW_SENSITIVE", "adaptive": True, "skew": True, "coalesce": True,
         "broadcast_threshold": "-1", "skew_threshold": "16KB", "skew_factor": "2.0",
         "advisory_partition_size": "16KB", "description": "Forced shuffle join with lower skew threshold"},
        {"name": "STATIC_SORTMERGE", "adaptive": False, "skew": False, "coalesce": False,
         "broadcast_threshold": "-1", "skew_threshold": "default", "skew_factor": "default",
         "advisory_partition_size": "default", "description": "AQE disabled and broadcast disabled"},
    ]
