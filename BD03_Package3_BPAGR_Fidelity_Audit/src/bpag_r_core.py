"""Paper-inspired BPAG-R core for the BD-03 Spark 3.5 project.

Implements the paper's step-size sampling shape, estimated-frequency scaling,
Eq. (11) partition-count recommendation, HWKP weighted assignment, LWKP
MurmurHash + deterministic collision probing, and Algorithm 5 lookup order.

Important: this is a transparent Python/RDD-level research reproduction aid,
not a patch to Spark's JVM ShuffleDependency/HashPartitioner and not a Catalyst
rule. See docs/PAPER_FIDELITY.md for fidelity boundaries.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import ceil, gcd
from typing import Dict, Iterable, List, Mapping, Sequence, Tuple
import random
import struct


def murmurhash3_32(data: bytes, seed: int = 42) -> int:
    """MurmurHash3 x86_32, returning an unsigned 32-bit value."""
    c1, c2 = 0xCC9E2D51, 0x1B873593
    h1 = seed & 0xFFFFFFFF
    nblocks = len(data) // 4
    for i in range(nblocks):
        k1 = struct.unpack_from("<I", data, i * 4)[0]
        k1 = (k1 * c1) & 0xFFFFFFFF
        k1 = ((k1 << 15) | (k1 >> 17)) & 0xFFFFFFFF
        k1 = (k1 * c2) & 0xFFFFFFFF
        h1 ^= k1
        h1 = ((h1 << 13) | (h1 >> 19)) & 0xFFFFFFFF
        h1 = (h1 * 5 + 0xE6546B64) & 0xFFFFFFFF

    tail = data[nblocks * 4:]
    k1 = 0
    if len(tail) == 3:
        k1 ^= tail[2] << 16
    if len(tail) >= 2:
        k1 ^= tail[1] << 8
    if len(tail) >= 1:
        k1 ^= tail[0]
        k1 = (k1 * c1) & 0xFFFFFFFF
        k1 = ((k1 << 15) | (k1 >> 17)) & 0xFFFFFFFF
        k1 = (k1 * c2) & 0xFFFFFFFF
        h1 ^= k1

    h1 ^= len(data)
    h1 ^= h1 >> 16
    h1 = (h1 * 0x85EBCA6B) & 0xFFFFFFFF
    h1 ^= h1 >> 13
    h1 = (h1 * 0xC2B2AE35) & 0xFFFFFFFF
    h1 ^= h1 >> 16
    return h1 & 0xFFFFFFFF


def stable_key_hash(key: object, seed: int = 42) -> int:
    return murmurhash3_32(str(key).encode("utf-8"), seed)


def step_size_sample_partition(
    rows: Sequence[object],
    sample_ratio: float = 0.15,
    seed: int = 42,
    mu1: float = 0.6,
    mu2: float = 0.6,
) -> List[object]:
    """Algorithm-1-shaped step sampling on one already materialized partition.

    The paper states μ1 ≤ μ2 and μ1+μ2 ≥ 1.2, accepts when σ1+σ2 ≥ 0.5,
    and advances pos by si+1 only on an accepted sample. `si` is sampled from
    a ratio-derived interval; an attempt cap prevents an infinite loop when
    repeated candidates are rejected. The cap fallback is counted externally
    only by checking returned sample size versus target.
    """
    if not 0 < sample_ratio <= 1:
        raise ValueError("sample_ratio must be in (0, 1].")
    if not (0 <= mu1 <= mu2 and mu1 + mu2 >= 1.2):
        raise ValueError("Require 0 <= mu1 <= mu2 and mu1 + mu2 >= 1.2.")
    if not rows:
        return []
    if sample_ratio == 1:
        return list(rows)

    rng = random.Random(seed)
    n = len(rows)
    target = max(1, min(n, int(ceil(n * sample_ratio))))
    max_step = max(0, int(round(1.0 / sample_ratio)) - 1)
    pos = 0
    sampled: List[object] = []
    sampled_indices = set()
    sampled_freq: Dict[str, int] = {}
    attempts = 0
    max_attempts = max(100, target * 100)

    while pos < n and len(sampled) < target and attempts < max_attempts:
        attempts += 1
        step = rng.randint(0, max_step)
        cur = pos + step
        if cur >= n:
            # Keep the last valid position available for sampling.
            step = max(0, n - pos - 1)
            cur = pos + step
        key = str(rows[cur])
        seen = sampled_freq.get(key, 0)
        avg = (len(sampled) / max(1, len(sampled_freq))) if sampled_freq else 0.0
        if avg <= 0:
            sigma2 = 0.0
        elif seen - avg <= 0:
            sigma2 = seen / avg
        else:
            sigma2 = (seen / avg) + rng.uniform(0.0, mu2)
        sigma1 = rng.uniform(0.0, mu1)
        if sigma1 + sigma2 >= 0.5:
            sampled.append(rows[cur])
            sampled_indices.add(cur)
            sampled_freq[key] = seen + 1
            pos += step + 1

    # Bounded deterministic fallback for the rare case of repeated rejections.
    if len(sampled) < target:
        for idx in range(n):
            if idx not in sampled_indices:
                sampled.append(rows[idx])
                sampled_indices.add(idx)
                if len(sampled) >= target:
                    break
    return sampled[:target]


def estimate_frequencies(sampled_frequencies: Mapping[str, int], sample_ratio: float) -> Dict[str, float]:
    if not 0 < sample_ratio <= 1:
        raise ValueError("sample_ratio must be in (0, 1].")
    return {str(k): float(v) / sample_ratio for k, v in sampled_frequencies.items()}


def recommend_partition_count(sample_count: int, vmax: int, executor_cores: int) -> Dict[str, int]:
    """Equation (11): Np = pc / gcd(Vmax, Ap), where Ap=pc/Cluc.

    Integer Ap is floor(pc/cores), bounded to at least 1. This function reports
    the raw equation result; the paper separately discusses adjusting Vmax/Ap
    when the GCD is too small. That adjustment is exposed as a fidelity caveat
    rather than silently inventing an undocumented adjustment rule.
    """
    if sample_count <= 0 or vmax <= 0 or executor_cores <= 0:
        raise ValueError("sample_count, vmax and executor_cores must be positive.")
    ap = max(1, sample_count // executor_cores)
    g = max(1, gcd(int(vmax), int(ap)))
    np = max(1, sample_count // g)
    return {"pc": int(sample_count), "vmax": int(vmax), "executor_cores": int(executor_cores),
            "ap": ap, "gcd": g, "recommended_partitions": np,
            "gcd_adjustment_required": int(g == 1)}


@dataclass
class BPAGRPlan:
    num_partitions: int
    high_weight_keys: Dict[str, int]
    low_weight_keys: Dict[str, int]
    key_to_partition: Dict[str, int]
    estimated_frequencies: Dict[str, float]
    initial_partition_weight: float
    hash_seed: int
    sample_ratio: float
    high_weight_percent: float
    high_tol: float
    low_tol: float

    def get_partition(self, key: object) -> int:
        """Algorithm-5 lookup order: R (HWKP), Tc (LWKP conflicts), hash fallback."""
        k = str(key)
        if k in self.high_weight_keys:
            return self.high_weight_keys[k]
        if k in self.low_weight_keys:
            return self.low_weight_keys[k]
        return stable_key_hash(k, self.hash_seed) % self.num_partitions


def build_bpag_r_plan(
    sampled_frequencies: Mapping[str, int],
    sample_ratio: float,
    num_partitions: int,
    high_weight_percent: float = 10.0,
    hash_seed: int = 42,
    high_tol: float = 0.92,
    low_tol: float = 0.97,
    probe_sequence: Sequence[int] = (1, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31),
) -> BPAGRPlan:
    """Build HWKP R and LWKP Tc using estimated frequencies, never exact counts."""
    if num_partitions < 2:
        raise ValueError("num_partitions must be at least 2.")
    if not 0 < high_weight_percent <= 100:
        raise ValueError("high_weight_percent must be in (0, 100].")
    if not (0.90 <= high_tol < 0.95):
        raise ValueError("Paper's HWKP tolerance range is 0.90 <= tol < 0.95.")
    if not (0.95 <= low_tol < 1.0):
        raise ValueError("Paper's LWKP tolerance range is 0.95 <= tol < 1.0.")
    estimated = estimate_frequencies(sampled_frequencies, sample_ratio)
    if not estimated:
        raise ValueError("No sampled keys available to build BPAG-R plan.")

    # Paper describes top n% of the estimated frequency distribution as HWK.
    ranked = sorted(estimated.items(), key=lambda kv: (-kv[1], kv[0]))
    high_n = max(1, int(ceil(len(ranked) * high_weight_percent / 100.0)))
    high_items = ranked[:high_n]
    low_items = ranked[high_n:]

    total_est = sum(estimated.values())
    avg_capacity = max(1.0, total_est / num_partitions)
    remaining = [avg_capacity] * num_partitions
    high_map: Dict[str, int] = {}
    # HWKP: repeatedly assign a heavy key to the split with the greatest
    # available estimated capacity, then subtract its estimated key weight.
    for key, weight in high_items:
        idx = max(range(num_partitions), key=lambda i: (remaining[i], -i))
        high_map[key] = idx
        remaining[idx] -= weight
        # A depleted split is no longer preferred while alternatives remain.
        if remaining[idx] < avg_capacity * (1.0 - high_tol):
            remaining[idx] = min(remaining[idx], 0.0)

    # LWKP: MurmurHash first; if the split exceeds Wb, use deterministic
    # pseudo-random arithmetic probing p=(t + Di) mod Np and remember Tc.
    wb = max(1.0, avg_capacity * low_tol)
    low_load = [0] * num_partitions
    low_map: Dict[str, int] = {}
    seq = tuple(int(x) for x in probe_sequence) or (1,)
    for key, _weight in sorted(low_items, key=lambda kv: (kv[1], kv[0])):
        t = stable_key_hash(key, hash_seed) % num_partitions
        if low_load[t] + 1 <= wb:
            p = t
        else:
            p = -1
            for d in seq:
                candidate = (t + d) % num_partitions
                if low_load[candidate] + 1 <= wb:
                    p = candidate
                    break
            if p < 0:
                # The paper assumes a suitable split can be found. This safe
                # fallback avoids an infinite probe if all partitions saturate.
                p = min(range(num_partitions), key=lambda i: (low_load[i], i))
            # Tc stores only keys whose initial MurmurHash slot conflicted.
            low_map[key] = p
        low_load[p] += 1

    return BPAGRPlan(
        num_partitions=num_partitions,
        high_weight_keys=high_map,
        low_weight_keys=low_map,
        key_to_partition={**high_map, **low_map},
        estimated_frequencies=estimated,
        initial_partition_weight=avg_capacity,
        hash_seed=hash_seed,
        sample_ratio=sample_ratio,
        high_weight_percent=high_weight_percent,
        high_tol=high_tol,
        low_tol=low_tol,
    )


def sample_partitions(partitions: Sequence[Sequence[object]], sample_ratio: float = 0.15, seed: int = 42) -> Tuple[Dict[str, int], int, int]:
    """Sample each map-side partition independently and merge Thash."""
    total_rows = sum(len(p) for p in partitions)
    sampled_freq: Dict[str, int] = {}
    sampled_rows = 0
    for partition_id, part in enumerate(partitions):
        sample = step_size_sample_partition(part, sample_ratio, seed + partition_id)
        sampled_rows += len(sample)
        for key in sample:
            skey = str(key)
            sampled_freq[skey] = sampled_freq.get(skey, 0) + 1
    return sampled_freq, sampled_rows, total_rows
