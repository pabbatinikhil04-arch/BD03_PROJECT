"""
BPAG-R: Spark 3.5 reimplementation of the BPAG partition-generation logic.

Implements:
1. Importance-based step-size sampling (paper Algorithm 1).
2. Partition granularity calculation (Equations 9-11).
3. High-weight key assignment (Algorithm 3).
4. Low-weight key assignment with MurmurHash3 and collision probing
   (Algorithm 4).

This module is independent of Spark so its logic can be unit-tested first.
"""

import math
import random
import struct
from collections import Counter


def murmurhash3_32(value, seed=0):
    """MurmurHash3 x86 32-bit implementation."""
    data = str(value).encode("utf-8")
    length = len(data)
    h = seed
    c1 = 0xcc9e2d51
    c2 = 0x1b873593

    rounded = length & 0xfffffffc

    for i in range(0, rounded, 4):
        k = struct.unpack_from("<I", data, i)[0]
        k = (k * c1) & 0xffffffff
        k = ((k << 15) | (k >> 17)) & 0xffffffff
        k = (k * c2) & 0xffffffff

        h ^= k
        h = ((h << 13) | (h >> 19)) & 0xffffffff
        h = (h * 5 + 0xe6546b64) & 0xffffffff

    tail = data[rounded:]
    k = 0

    if len(tail) >= 3:
        k ^= tail[2] << 16
    if len(tail) >= 2:
        k ^= tail[1] << 8
    if len(tail) >= 1:
        k ^= tail[0]
        k = (k * c1) & 0xffffffff
        k = ((k << 15) | (k >> 17)) & 0xffffffff
        k = (k * c2) & 0xffffffff
        h ^= k

    h ^= length
    h ^= h >> 16
    h = (h * 0x85ebca6b) & 0xffffffff
    h ^= h >> 13
    h = (h * 0xc2b2ae35) & 0xffffffff
    h ^= h >> 16

    return h & 0xffffffff


def step_size_sample(
    partitions,
    sample_rate=0.03,
    mu1=0.6,
    mu2=0.6,
    seed=42
):
    """
    Importance-based step-size sampling.

    partitions: iterable of partitions; each partition is an iterable
                of keys in their observed order.
    Returns sampled key frequencies and actual sample count.

    mu1 and mu2 satisfy the paper's constraints:
    mu1 <= mu2 and mu1 + mu2 >= 1.2.
    """
    if not (0 <= mu1 <= mu2 <= 1):
        raise ValueError("Require 0 <= mu1 <= mu2 <= 1.")
    if mu1 + mu2 < 1.2:
        raise ValueError("Require mu1 + mu2 >= 1.2.")
    if not (0 < sample_rate <= 1):
        raise ValueError("sample_rate must be in (0, 1].")

    rng = random.Random(seed)
    sampled = Counter()
    actual_samples = 0

    for partition in partitions:
        values = list(partition)
        remaining = len(values)
        required = min(remaining, max(1, math.ceil(remaining * sample_rate)))

        pos = 0
        local_counts = Counter()

        while remaining > 0 and required > 0:
            u = max(rng.random(), 1e-12)
            step = math.floor(remaining * (1 - u ** (1 / required)))

            current_key = values[pos]
            current_frequency = local_counts[current_key]
            total_seen = sum(local_counts.values())

            if total_seen == 0 or current_frequency <= (
                total_seen / max(1, len(local_counts))
            ):
                sigma2 = 0.0
            else:
                sigma2 = min(
                    1.0,
                    (current_frequency / max(1, total_seen))
                    + rng.uniform(0, mu2)
                )

            sigma1 = rng.uniform(0, mu1)

            if sigma1 + sigma2 >= 0.5:
                key = values[pos + step]
                sampled[key] += 1
                local_counts[key] += 1
                actual_samples += 1

                advance = step + 1
                pos += advance
                remaining -= advance
                required -= 1
            else:
                # Rejected step: retry with a new random step.
                continue

            if pos >= len(values):
                break

    return dict(sampled), actual_samples


def estimate_key_distribution(sampled_counts, sample_rate):
    """Algorithm 2: estimate intermediate key frequencies."""
    if not (0 < sample_rate <= 1):
        raise ValueError("sample_rate must be in (0, 1].")

    return {
        key: count / sample_rate
        for key, count in sampled_counts.items()
    }


def calculate_partition_count(
    sampled_pair_count,
    executor_cores,
    cluster_executors,
    max_key_frequency,
    phi=2
):
    """
    Equations 9-11:
      Ap = pc / cluster_cores
      Bp = gcd(Vmax, Ap)
      Np = pc / Bp

    If the GCD is too small, adjust the operands to multiples
    of phi, as described in Section 4.3.
    """
    if sampled_pair_count <= 0:
        raise ValueError("sampled_pair_count must be positive.")
    if executor_cores <= 0 or cluster_executors <= 0:
        raise ValueError("Core and executor counts must be positive.")

    cluster_cores = executor_cores * cluster_executors
    ap = max(1, round(sampled_pair_count / cluster_cores))
    vmax = max(1, int(max_key_frequency))

    gcd_value = math.gcd(vmax, ap)

    if gcd_value < phi:
        adjusted_vmax = max(phi, (vmax // phi) * phi)
        adjusted_ap = max(phi, (ap // phi) * phi)
        gcd_value = math.gcd(adjusted_vmax, adjusted_ap)

        if gcd_value < phi:
            gcd_value = phi

    partitions = max(1, math.ceil(sampled_pair_count / gcd_value))

    return {
        "sampled_pairs": sampled_pair_count,
        "cluster_cores": cluster_cores,
        "Ap": ap,
        "Vmax": vmax,
        "gcd": gcd_value,
        "partition_count": partitions,
        "phi": phi
    }




def assign_high_weight_keys(
    estimated_counts,
    partition_count,
    sample_rate=0.03,
    tolerance=0.92,
    total_weight=None
):
    """
    Assign high-weight keys using weighted remaining-capacity scheduling.
    Keys are processed in descending estimated-frequency order.
    Each key is assigned to the eligible partition with the greatest
    remaining capacity.
    """
    if partition_count <= 0:
        raise ValueError("partition_count must be positive.")
    if not (0 < sample_rate <= 1):
        raise ValueError("sample_rate must be in (0, 1].")
    if not (0 < tolerance <= 1):
        raise ValueError("tolerance must be in (0, 1].")
    if any(float(v) < 0 for v in estimated_counts.values()):
        raise ValueError("Key frequencies cannot be negative.")

    total = (
        float(total_weight)
        if total_weight is not None
        else sum(float(v) for v in estimated_counts.values())
    )
    if total < 0:
        raise ValueError("total_weight cannot be negative.")

    average = total / partition_count
    remaining = [average] * partition_count
    available = [True] * partition_count
    assignments = {}

    ordered = sorted(
        estimated_counts.items(),
        key=lambda item: (-float(item[1]), str(item[0]))
    )

    # A partition is treated as full when its remaining capacity
    # falls below the permitted reserve.
    reserve = average * (1.0 - tolerance)

    for key, frequency in ordered:
        frequency = float(frequency)

        eligible = [i for i in range(partition_count) if available[i]]
        if not eligible:
            eligible = list(range(partition_count))

        target = max(eligible, key=lambda i: (remaining[i], -i))
        assignments[key] = target
        remaining[target] -= frequency

        if remaining[target] <= reserve:
            available[target] = False

    loads = [average - value for value in remaining]
    return assignments, loads


def assign_low_weight_keys(
    low_keys,
    split_weights,
    tolerance=0.97,
    seed=42
):
    """
    Assign low-weight keys using MurmurHash3 and deterministic
    pseudo-random collision probing.
    """
    partition_count = len(split_weights)
    if partition_count <= 0:
        raise ValueError("At least one partition is required.")
    if not (0 < tolerance <= 1):
        raise ValueError("tolerance must be in (0, 1].")

    weights = [float(v) for v in split_weights]
    if any(v < 0 for v in weights):
        raise ValueError("Initial partition loads cannot be negative.")

    items = list(low_keys.items()) if isinstance(low_keys, dict) else [
        (key, 1.0) for key in low_keys
    ]
    if any(float(v) < 0 for _, v in items):
        raise ValueError("Key frequencies cannot be negative.")

    total_weight = sum(weights) + sum(float(v) for _, v in items)
    balance_limit = (total_weight / partition_count) * tolerance

    rng = random.Random(seed)
    probes = list(range(1, partition_count))
    rng.shuffle(probes)

    assignments = {}
    conflict_table = {}

    for key, frequency in items:
        frequency = float(frequency)

        if key in conflict_table:
            target = conflict_table[key]
        else:
            hashed = murmurhash3_32(key) % partition_count

            if weights[hashed] + frequency <= balance_limit:
                target = hashed
            else:
                target = None
                for delta in probes:
                    candidate = (hashed + delta) % partition_count
                    if weights[candidate] + frequency <= balance_limit:
                        target = candidate
                        break

                if target is None:
                    target = min(
                        range(partition_count),
                        key=lambda i: (weights[i], i)
                    )

                conflict_table[key] = target

        weights[target] += frequency
        assignments[key] = target

    return assignments, weights, conflict_table


def build_partition_plan(
    estimated_counts,
    partition_count,
    sample_rate=0.03,
    high_weight_fraction=0.20,
    tolerance=0.92,
    seed=42
):
    """Build a complete key-to-partition plan using estimated frequencies."""
    if partition_count <= 0:
        raise ValueError("partition_count must be positive.")

    if not (0 < high_weight_fraction <= 1):
        raise ValueError("high_weight_fraction must be in (0, 1].")

    if not (0 < tolerance <= 1):
        raise ValueError("tolerance must be in (0, 1].")

    if any(float(v) < 0 for v in estimated_counts.values()):
        raise ValueError("Key frequencies cannot be negative.")

    ordered = sorted(
        estimated_counts.items(),
        key=lambda item: (-float(item[1]), str(item[0]))
    )

    if not ordered:
        raise ValueError("estimated_counts cannot be empty.")

    high_count = max(
        1,
        math.ceil(len(ordered) * high_weight_fraction)
    )

    high_items = ordered[:high_count]
    low_items = ordered[high_count:]

    high_map, high_loads = assign_high_weight_keys(
        dict(high_items),
        partition_count,
        sample_rate,
        tolerance,
        total_weight=sum(float(v) for v in estimated_counts.values())
    )

    low_map, final_weights, conflicts = assign_low_weight_keys(
        dict(low_items),
        high_loads,
        tolerance=min(0.99, max(0.95, tolerance)),
        seed=seed
    )

    all_assignments = {**high_map, **low_map}

    return {
        "partition_count": partition_count,
        "high_weight_assignments": high_map,
        "low_weight_assignments": low_map,
        "conflict_table": conflicts,
        "partition_weights": final_weights,
        "all_assignments": all_assignments
    }
