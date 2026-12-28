"""Core helpers for sampled heavy-key, two-stage aggregation validation.

This is an aggregation-specific extension. It is not the original BPAG
partitioner and does not claim JVM/Catalyst integration.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from math import ceil
from statistics import median, pstdev, mean
from typing import Dict, Iterable, List, Sequence, Tuple


def murmur3_32(value: object, seed: int = 0) -> int:
    """Stable MurmurHash3 x86_32 over UTF-8 string representation."""
    data = str(value).encode("utf-8")
    length = len(data)
    nblocks = length // 4
    h1 = seed & 0xFFFFFFFF
    c1, c2 = 0xCC9E2D51, 0x1B873593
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


def select_top_keys(counts: Dict[int, int], universe_size: int,
                    top_fraction: float = 0.01) -> List[int]:
    """Select a fixed top fraction of keys by observed count, stable tie-break."""
    if universe_size <= 0:
        raise ValueError("universe_size must be positive")
    if not (0 < top_fraction <= 1):
        raise ValueError("top_fraction must be in (0, 1]")
    n = max(1, ceil(universe_size * top_fraction))
    return [int(k) for k, _ in sorted(counts.items(), key=lambda kv: (-int(kv[1]), int(kv[0])))[:n]]


def salt_for_row(row_id: int, salt_buckets: int) -> int:
    """Deterministically spread rows of one selected key over salt buckets."""
    if salt_buckets <= 0:
        raise ValueError("salt_buckets must be positive")
    return murmur3_32(int(row_id)) % salt_buckets


def aggregate_pairs(pairs: Iterable[Tuple[object, int]]) -> Dict[object, int]:
    out: Dict[object, int] = defaultdict(int)
    for key, value in pairs:
        out[key] += int(value)
    return dict(out)


def partition_load_metrics(loads: Sequence[int]) -> Dict[str, float | int | None]:
    vals = [int(x) for x in loads]
    nonzero = [x for x in vals if x > 0]
    med_nonzero = float(median(nonzero)) if nonzero else 0.0
    mu = float(mean(vals)) if vals else 0.0
    sd = float(pstdev(vals)) if len(vals) > 1 else 0.0
    return {
        "partition_count": len(vals),
        "total_shuffle_records": sum(vals),
        "nonempty_partitions": len(nonzero),
        "min_partition_records": min(vals) if vals else 0,
        "max_partition_records": max(vals) if vals else 0,
        "median_nonempty_partition_records": med_nonzero,
        "max_to_median_nonempty_ratio": (max(vals) / med_nonzero) if med_nonzero else None,
        "coefficient_of_variation_all_partitions": (sd / mu) if mu else None,
    }


def detection_scores(sampled: Sequence[int], oracle: Sequence[int]) -> Dict[str, float | int]:
    s, o = set(sampled), set(oracle)
    tp = len(s & o)
    precision = tp / len(s) if s else 0.0
    recall = tp / len(o) if o else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"true_positive": tp, "sampled_count": len(s), "oracle_count": len(o),
            "precision": precision, "recall": recall, "f1": f1}
