"""Pure helpers for Package 16 BPAG-R join-key routing feasibility audit."""
from __future__ import annotations
import math
from collections import defaultdict
from typing import Mapping

from bpag_r_core import build_partition_plan, murmurhash3_32


def compute_join_weights(counts_by_table: Mapping[str, Mapping[str, int]], tables: list[str]) -> dict[str, int]:
    """Estimated join output multiplicity per common movie_id (product of side counts)."""
    if not tables:
        raise ValueError("tables cannot be empty")
    keys = set(counts_by_table[tables[0]])
    for table in tables[1:]:
        keys.intersection_update(counts_by_table[table])
    weights = {}
    for key in sorted(keys, key=str):
        product = 1
        for table in tables:
            value = float(counts_by_table[table][key])
            if not math.isfinite(value) or value < 0:
                raise ValueError("row counts must be finite and non-negative")
            product *= value
        if product > 0:
            # Preserve fractional sampled estimates; exact integer counts still
            # produce integer-valued floats without truncating Algorithm 2 output.
            weights[str(key)] = product
    return weights


def hash_assignments(weights: Mapping[str, int], partition_count: int) -> dict[str, int]:
    if partition_count <= 0:
        raise ValueError("partition_count must be positive")
    return {str(k): murmurhash3_32(str(k)) % partition_count for k in weights}


def evaluate_assignments(
    exact_weights: Mapping[str, int],
    assignments: Mapping[str, int],
    partition_count: int,
    fallback_hash: bool = True,
) -> tuple[list[dict], dict]:
    """Evaluate predicted routing using exact join-work weights, not sampled weights."""
    if partition_count <= 0:
        raise ValueError("partition_count must be positive")
    if not exact_weights:
        raise ValueError("exact_weights cannot be empty")
    loads = [0] * partition_count
    assignment_rows = []
    fallback_count = 0
    for key, weight_raw in sorted(exact_weights.items(), key=lambda x: str(x[0])):
        weight = int(weight_raw)
        if weight < 0:
            raise ValueError("exact weights cannot be negative")
        if str(key) in assignments:
            pid = int(assignments[str(key)])
            source = "BPAG_R_PLAN"
        elif fallback_hash:
            pid = murmurhash3_32(str(key)) % partition_count
            source = "MURMUR3_FALLBACK"
            fallback_count += 1
        else:
            raise ValueError(f"no partition assignment for key {key}")
        if not 0 <= pid < partition_count:
            raise ValueError("partition id outside configured range")
        loads[pid] += weight
        assignment_rows.append({
            "movie_id": str(key), "exact_join_work": weight,
            "partition_id": pid, "assignment_source": source,
        })
    total = sum(loads)
    mean = total / partition_count
    ordered = sorted(loads)
    max_load = max(loads)
    variance = sum((x - mean) ** 2 for x in loads) / partition_count
    max_key = max(int(v) for v in exact_weights.values())
    metrics = {
        "total_exact_join_work": total,
        "partition_count": partition_count,
        "nonempty_partitions": sum(x > 0 for x in loads),
        "min_partition_load": min(loads),
        "median_partition_load": ordered[len(ordered) // 2],
        "mean_partition_load": mean,
        "max_partition_load": max_load,
        "max_to_mean_load_ratio": (max_load / mean) if mean else 0.0,
        "partition_load_cv": (math.sqrt(variance) / mean) if mean else 0.0,
        "max_single_key_fraction": max_key / total if total else 0.0,
        "single_key_lower_bound_max_to_mean": (max_key / mean) if mean else 0.0,
        "sampled_key_fallback_count": fallback_count,
        "assigned_key_count": len(assignment_rows),
        "load_conservation_pass": sum(loads) == total,
    }
    for row in assignment_rows:
        row["key_work_fraction"] = row["exact_join_work"] / total if total else 0.0
    return assignment_rows, metrics


def build_bpag_plan(estimated_weights: Mapping[str, int], partition_count: int, seed: int = 42, sample_rate: float = 0.15):
    if not estimated_weights:
        return None
    return build_partition_plan(
        {str(k): float(v) for k, v in estimated_weights.items()},
        partition_count=partition_count,
        sample_rate=sample_rate,
        high_weight_fraction=0.20,
        tolerance=0.92,
        seed=seed,
    )


def summarize_sampling(exact_counts: Mapping[str, int], sampled_counts: Mapping[str, int], rate: float,
                       table: str, cohort: str) -> dict:
    if not 0 < rate <= 1:
        raise ValueError("rate must be in (0,1]")
    exact_keys = set(exact_counts)
    sampled_keys = set(sampled_counts)
    exact_mass = sum(int(v) for v in exact_counts.values())
    estimate_mass = sum(float(v) / rate for v in sampled_counts.values())
    return {
        "cohort": cohort, "table": table, "configured_sample_rate": rate,
        "exact_rows": exact_mass, "exact_distinct_keys": len(exact_keys),
        "sampled_rows": sum(int(v) for v in sampled_counts.values()),
        "sampled_distinct_keys": len(sampled_keys),
        "distinct_key_recall_pct": 100.0 * len(exact_keys & sampled_keys) / len(exact_keys) if exact_keys else 0.0,
        "estimated_row_mass": estimate_mass,
        "estimated_mass_error_pct": 100.0 * abs(estimate_mass - exact_mass) / exact_mass if exact_mass else 0.0,
    }
