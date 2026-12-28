"""Pure-Python helpers for Package 17 selective heavy-key splitting."""
from __future__ import annotations

import hashlib
import math
from typing import Dict, Iterable, List, Sequence, Tuple, TypeVar

K = TypeVar("K")


def select_hot_keys(frequencies: Dict[K, int], fraction: float = 0.25, min_keys: int = 1) -> List[K]:
    """Select the top ceil(fraction * nonzero keys), deterministically."""
    if not 0 < fraction <= 1:
        raise ValueError("fraction must be in (0, 1]")
    if min_keys < 1:
        raise ValueError("min_keys must be >= 1")
    items = [(key, int(count)) for key, count in frequencies.items()]
    if any(count < 0 for _, count in items):
        raise ValueError("frequencies cannot be negative")
    items = [(key, count) for key, count in items if count > 0]
    if not items:
        return []
    n = min(len(items), max(min_keys, int(math.ceil(len(items) * fraction))))
    items.sort(key=lambda pair: (-pair[1], str(pair[0])))
    return [key for key, _ in items[:n]]


def stable_salt(key: object, payload: object, buckets: int) -> int:
    """Deterministic helper used by unit tests and documentation examples."""
    if buckets < 1:
        raise ValueError("buckets must be >= 1")
    raw = f"{key!r}|{payload!r}".encode("utf-8")
    return int.from_bytes(hashlib.blake2b(raw, digest_size=8).digest(), "big") % buckets


def salted_join_pair_count(left_counts_by_salt: Sequence[int], right_count: int) -> int:
    """Count matches when right rows are replicated to every salt bucket."""
    if right_count < 0 or any(x < 0 for x in left_counts_by_salt):
        raise ValueError("row counts cannot be negative")
    return sum(left_counts_by_salt) * right_count


def signature_digest(rows: Iterable[Tuple[object, int]]) -> str:
    """Stable digest for an aggregated (key, count) result signature."""
    normalized = sorted((str(k), int(v)) for k, v in rows)
    data = "\n".join(f"{k}\t{v}" for k, v in normalized).encode("utf-8")
    return hashlib.sha256(data).hexdigest()
