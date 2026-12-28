"""Deterministic, documented interpretation of BPAG Eq. 11 granularity adjustment.

The paper gives the raw Np equation and says Vmax/Ap should be adjusted when
GCD is too small, but it does not fully specify a deterministic search routine.
This module makes that adjustment reproducible and labels it as an
implementation interpretation rather than claiming source-code identity.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from math import ceil, gcd
from typing import Dict, Iterable, List, Tuple


@dataclass(frozen=True)
class GranularityPlan:
    sampled_rows_pc: int
    sampled_max_key_frequency_vmax: int
    executor_cores: int
    original_ap: int
    original_gcd: int
    raw_recommended_partitions: int
    phi_min_gcd: int
    adjusted_vmax: int
    adjusted_ap: int
    adjusted_gcd: int
    adjusted_recommended_partitions: int
    target_min_partitions: int
    target_max_partitions: int
    adjustment_policy: str

    def to_dict(self) -> Dict[str, int | str]:
        return asdict(self)


def _divisors(n: int) -> List[int]:
    vals = set()
    i = 1
    while i * i <= n:
        if n % i == 0:
            vals.add(i)
            vals.add(n // i)
        i += 1
    return sorted(vals)


def _nearby_multiples(value: int, divisor: int, radius: int = 3) -> List[int]:
    center = int(round(value / divisor))
    candidates = {max(divisor, (center + delta) * divisor) for delta in range(-radius, radius + 1)}
    return sorted(candidates, key=lambda x: (abs(x - value), x))


def recommend_partitions(pc: int, vmax: int, executor_cores: int) -> GranularityPlan:
    """Compute raw Eq. 11 and a deterministic bounded GCD adjustment.

    Policy: search divisors g of pc whose resulting Np=pc/g is between 3x
    and 4x executor cores (the paper reports adjusted granularities in this
    interval in its experiment discussion). For each g, move Vmax and Ap to
    nearby multiples of g and require gcd(adjusted Vmax, adjusted Ap) == g.
    Choose the lowest relative adjustment. The 3x-4x target is an explicit
    reconstruction policy, not a verbatim algorithm from the paper.
    """
    if pc <= 0 or vmax <= 0 or executor_cores <= 0:
        raise ValueError("pc, vmax and executor_cores must be positive")

    ap = max(1, pc // executor_cores)
    raw_gcd = gcd(vmax, ap)
    raw_np = max(1, pc // raw_gcd)
    target_min = 3 * executor_cores
    target_max = 4 * executor_cores
    phi = max(1, ceil(pc / target_max))

    candidates: List[Tuple[float, int, int, int, int]] = []
    for g in _divisors(pc):
        nparts = pc // g
        if not (target_min <= nparts <= target_max) or g < phi:
            continue
        for v_adj in _nearby_multiples(vmax, g):
            for ap_adj in _nearby_multiples(ap, g):
                actual_gcd = gcd(v_adj, ap_adj)
                if actual_gcd != g:
                    continue
                score = abs(v_adj - vmax) / vmax + abs(ap_adj - ap) / ap
                candidates.append((score, g, v_adj, ap_adj, nparts))

    if candidates:
        _, g, v_adj, ap_adj, nparts = min(candidates)
        policy = "BOUNDED_GCD_RECONSTRUCTION_3X_TO_4X_CORES"
    else:
        # Transparent fallback: retain raw Equation 11 rather than inventing
        # a value when no nearby divisor satisfies the target band.
        g, v_adj, ap_adj, nparts = raw_gcd, vmax, ap, raw_np
        policy = "RAW_EQUATION_11_FALLBACK_NO_FEASIBLE_NEARBY_GCD"

    return GranularityPlan(
        sampled_rows_pc=pc,
        sampled_max_key_frequency_vmax=vmax,
        executor_cores=executor_cores,
        original_ap=ap,
        original_gcd=raw_gcd,
        raw_recommended_partitions=raw_np,
        phi_min_gcd=phi,
        adjusted_vmax=v_adj,
        adjusted_ap=ap_adj,
        adjusted_gcd=g,
        adjusted_recommended_partitions=nparts,
        target_min_partitions=target_min,
        target_max_partitions=target_max,
        adjustment_policy=policy,
    )


def murmur3_32(value: object, seed: int = 0) -> int:
    """Stable MurmurHash3 x86_32 implementation for UTF-8 key strings."""
    data = str(value).encode("utf-8")
    length = len(data)
    nblocks = length // 4
    h1 = seed & 0xFFFFFFFF
    c1 = 0xCC9E2D51
    c2 = 0x1B873593

    for block in range(nblocks):
        i = block * 4
        k1 = int.from_bytes(data[i:i + 4], "little")
        k1 = (k1 * c1) & 0xFFFFFFFF
        k1 = ((k1 << 15) | (k1 >> 17)) & 0xFFFFFFFF
        k1 = (k1 * c2) & 0xFFFFFFFF
        h1 ^= k1
        h1 = ((h1 << 13) | (h1 >> 19)) & 0xFFFFFFFF
        h1 = (h1 * 5 + 0xE6546B64) & 0xFFFFFFFF

    tail = data[nblocks * 4:]
    k1 = 0
    if len(tail) >= 3:
        k1 ^= tail[2] << 16
    if len(tail) >= 2:
        k1 ^= tail[1] << 8
    if len(tail) >= 1:
        k1 ^= tail[0]
        k1 = (k1 * c1) & 0xFFFFFFFF
        k1 = ((k1 << 15) | (k1 >> 17)) & 0xFFFFFFFF
        k1 = (k1 * c2) & 0xFFFFFFFF
        h1 ^= k1

    h1 ^= length
    h1 ^= h1 >> 16
    h1 = (h1 * 0x85EBCA6B) & 0xFFFFFFFF
    h1 ^= h1 >> 13
    h1 = (h1 * 0xC2B2AE35) & 0xFFFFFFFF
    h1 ^= h1 >> 16
    return h1 & 0xFFFFFFFF


def build_key_partition_map(
    sampled_counts: Dict[str, int], num_partitions: int,
    top_fraction: float = 0.10, tolerance: float = 0.95,
) -> Tuple[Dict[str, int], Dict[str, object]]:
    """Build an HWKP/LWKP-inspired deterministic key-to-partition map.

    High-weight keys are greedily assigned to the least-loaded split. Low-
    weight keys begin with MurmurHash3 and use deterministic probing when the
    estimated split load would exceed the tolerance target. This is a clear,
    testable interpretation of the paper's HWKP/LWKP pseudocode.
    """
    if not sampled_counts or num_partitions <= 0:
        raise ValueError("sampled_counts and num_partitions must be non-empty/positive")
    if not (0 < top_fraction <= 1) or not (0 < tolerance <= 1):
        raise ValueError("top_fraction and tolerance must be in (0, 1]")

    items = {str(k): max(0, int(v)) for k, v in sampled_counts.items()}
    ordered = sorted(items, key=lambda k: (-items[k], k))
    high_n = max(1, ceil(len(ordered) * top_fraction))
    high = set(ordered[:high_n])
    total = sum(items.values())
    capacity = max(1.0, total / num_partitions * tolerance)
    loads = [0.0] * num_partitions
    mapping: Dict[str, int] = {}

    for key in ordered:
        weight = float(items[key])
        if key in high:
            partition = min(range(num_partitions), key=lambda p: (loads[p], p))
        else:
            base = murmur3_32(key) % num_partitions
            if loads[base] + weight <= capacity:
                partition = base
            else:
                partition = -1
                # D_i is a fixed odd-step probe sequence; deterministic across runs.
                for di in range(1, 2 * num_partitions + 1, 2):
                    candidate = (base + di) % num_partitions
                    if loads[candidate] + weight <= capacity:
                        partition = candidate
                        break
                if partition < 0:
                    partition = min(range(num_partitions), key=lambda p: (loads[p], p))
        mapping[key] = partition
        loads[partition] += weight

    diagnostics = {
        "high_weight_key_count": len(high),
        "low_weight_key_count": len(items) - len(high),
        "estimated_total_weight": total,
        "estimated_capacity_per_partition": capacity,
        "max_estimated_partition_load": max(loads),
        "min_estimated_partition_load": min(loads),
        "collision_or_overflow_fallbacks": sum(
            1 for k in ordered if k not in high and mapping[k] != murmur3_32(k) % num_partitions
        ),
    }
    return mapping, diagnostics
