"""Pure helpers for the integrated four-strategy join workload audit.

This module models per-key join-pair work. It does not execute or time SQL joins.
"""
from __future__ import annotations

import hashlib
import math
import random
import statistics
from collections import Counter
from typing import Mapping

from bpag_r_core import build_partition_plan, murmurhash3_32


def zipf_keys(rows: int, domain: int, exponent: float, seed: int) -> list[int]:
    if rows <= 0 or domain <= 0 or exponent < 0:
        raise ValueError("rows/domain must be positive and exponent non-negative")
    rng = random.Random(seed)
    weights = [1.0 / (rank ** exponent) for rank in range(1, domain + 1)]
    total = sum(weights)
    cumulative = []
    running = 0.0
    for weight in weights:
        running += weight / total
        cumulative.append(running)
    from bisect import bisect_left
    return [bisect_left(cumulative, rng.random()) + 1 for _ in range(rows)]


def frequencies(keys: list[int]) -> dict[int, int]:
    return dict(Counter(keys))


def expected_join_pairs(left: Mapping[int, int], right: Mapping[int, int]) -> dict[int, int]:
    return {int(k): int(v) * int(right[k]) for k, v in left.items() if k in right and v and right[k]}


def signature(counts: Mapping[int, int]) -> str:
    payload = "\n".join(f"{int(k)}:{int(counts[k])}" for k in sorted(counts))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def hot_keys(pair_counts: Mapping[int, int], fraction: float = 0.01) -> set[int]:
    if not pair_counts:
        return set()
    if not 0 < fraction <= 1:
        raise ValueError("fraction must be in (0, 1]")
    n = max(1, math.ceil(len(pair_counts) * fraction))
    return {k for k, _ in sorted(pair_counts.items(), key=lambda x: (-x[1], x[0]))[:n]}


def _partition_hash(key: int, partitions: int) -> int:
    return int(murmurhash3_32(key) % partitions)


def _loads_from_allocations(allocations: list[tuple[int, int, int]]) -> tuple[list[int], dict[int, int]]:
    """allocations: (partition, key, output-pair-count)."""
    max_pid = max((pid for pid, _, _ in allocations), default=-1)
    if max_pid < 0:
        raise ValueError("allocations cannot be empty")
    loads = [0] * (max_pid + 1)
    per_key: dict[int, int] = {}
    for pid, key, amount in allocations:
        if pid < 0 or amount < 0:
            raise ValueError("invalid allocation")
        loads[pid] += amount
        per_key[key] = per_key.get(key, 0) + amount
    return loads, per_key


def hash_allocations(pair_counts: Mapping[int, int], partitions: int) -> list[tuple[int, int, int]]:
    if partitions <= 0:
        raise ValueError("partitions must be positive")
    return [(_partition_hash(k, partitions), int(k), int(v)) for k, v in pair_counts.items()]


def bpag_allocations(pair_counts: Mapping[int, int], partitions: int) -> list[tuple[int, int, int]]:
    """BPAG-R adapted oracle planner: one output key is assigned to one partition."""
    if not pair_counts:
        return []
    plan = build_partition_plan(dict(pair_counts), partitions, sample_rate=1.0, seed=20261226)
    assignments = plan["all_assignments"]
    return [(int(assignments[k]), int(k), int(v)) for k, v in pair_counts.items()]


def salting_allocations(pair_counts: Mapping[int, int], partitions: int, salt_factor: int) -> list[tuple[int, int, int]]:
    """Split top 1% key-pair work over deterministic salt lanes.

    Pair counts are divided exactly across salt lanes; this represents the logical
    output work distribution, not a materialized Cartesian join.
    """
    if partitions <= 0 or salt_factor < 2:
        raise ValueError("partitions must be positive and salt_factor >= 2")
    heavy = hot_keys(pair_counts)
    rows = []
    for key, value in pair_counts.items():
        value = int(value)
        if key not in heavy:
            rows.append((_partition_hash(key, partitions), int(key), value))
            continue
        q, r = divmod(value, salt_factor)
        for salt in range(salt_factor):
            amount = q + (1 if salt < r else 0)
            salted_key = int(key) * 1000003 + salt
            if amount:
                rows.append((_partition_hash(salted_key, partitions), int(key), amount))
    return rows


def broadcast_probe_chunks(probe_counts: Mapping[int, int], partitions: int) -> list[tuple[int, tuple[int, int]]]:
    """Build Spark pair-RDD records: (partition_id, (join_key, probe_count)).

    The outer 2-tuple is required by RDD.partitionBy; keeping this helper pure
    makes the Spark serialization shape directly unit-testable.
    """
    if partitions <= 0:
        raise ValueError("partitions must be positive")
    rows: list[tuple[int, tuple[int, int]]] = []
    for key, count in probe_counts.items():
        count = int(count)
        if count < 0:
            raise ValueError("probe counts must be non-negative")
        q, r = divmod(count, partitions)
        for pid in range(partitions):
            amount = q + (1 if pid < r else 0)
            if amount:
                rows.append((int(pid), (int(key), int(amount))))
    return rows


def broadcast_allocations(pair_counts: Mapping[int, int], partitions: int) -> list[tuple[int, int, int]]:
    """Idealized broadcast-hash join output work with balanced probe-side input.

    Each key's exact pair count is spread over all probe partitions. The Spark
    pipeline performs the map-side broadcast lookup; this helper defines the
    expected allocation used by the pure unit tests.
    """
    if partitions <= 0:
        raise ValueError("partitions must be positive")
    rows = []
    for key, value in pair_counts.items():
        q, r = divmod(int(value), partitions)
        for pid in range(partitions):
            amount = q + (1 if pid < r else 0)
            if amount:
                rows.append((pid, int(key), amount))
    return rows


def metrics(loads: list[int]) -> dict:
    if not loads or any(x < 0 for x in loads):
        raise ValueError("loads must be non-empty and non-negative")
    total = sum(loads)
    mean = total / len(loads) if loads else 0.0
    return {
        "partition_count": len(loads),
        "nonempty_partitions": sum(x > 0 for x in loads),
        "min_partition_pairs": min(loads),
        "median_partition_pairs": float(statistics.median(loads)),
        "mean_partition_pairs": mean,
        "max_partition_pairs": max(loads),
        "max_to_mean": max(loads) / mean if mean else 0.0,
        "cv": statistics.pstdev(loads) / mean if mean else 0.0,
        "total_join_pairs": total,
    }


def broadcast_feasibility(smaller_side_rows: int, max_rows: int, row_bytes: int = 64,
                           max_bytes: int = 16 * 1024 * 1024) -> tuple[bool, int, str]:
    if min(smaller_side_rows, max_rows, row_bytes, max_bytes) < 0:
        raise ValueError("broadcast inputs must be non-negative")
    estimated_bytes = smaller_side_rows * row_bytes
    ok = smaller_side_rows <= max_rows and estimated_bytes <= max_bytes
    reason = "WITHIN_CONFIGURED_LIMITS" if ok else "EXCEEDS_ROW_OR_BYTE_LIMIT"
    return ok, estimated_bytes, reason


def check_conservation(pair_counts: Mapping[int, int], allocations: list[tuple[int, int, int]]) -> bool:
    _, actual = _loads_from_allocations(allocations)
    return dict(actual) == {int(k): int(v) for k, v in pair_counts.items()}
