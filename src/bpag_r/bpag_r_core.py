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




# ALGORITHM_3_4_DRIVER_PLAN_FIX

def assign_high_weight_keys(
    estimated_counts,
    partition_count,
    sample_rate=0.03,
    tolerance=0.92,
    total_weight=None
):
    """Algorithm 3: assign each high-weight key to one split.

    The paper's Algorithm 3 selects the available split with the greatest
    remaining weight. We represent W consistently as *used load* here:
    choose the least-loaded open split (equivalent to greatest remaining
    capacity), add the key's estimated frequency, and close that split when
    its used load reaches tolerance * average_load.

    ``estimated_counts`` must already contain Algorithm 2 estimates
    (sampled count / sampling ratio). This function deliberately does not
    divide by ``sample_rate`` again.
    """
    if partition_count <= 0:
        raise ValueError("partition_count must be positive.")
    if not (0 < sample_rate <= 1):
        raise ValueError("sample_rate must be in (0, 1].")
    if not (0 < tolerance <= 1):
        raise ValueError("tolerance must be in (0, 1].")

    counts = {key: float(value) for key, value in estimated_counts.items()}
    if any((not math.isfinite(v)) or v < 0 for v in counts.values()):
        raise ValueError("Key frequencies must be finite and non-negative.")

    total = float(total_weight) if total_weight is not None else sum(counts.values())
    if not math.isfinite(total) or total + 1e-9 * max(1.0, abs(total)) < sum(counts.values()):
        raise ValueError("total_weight must be finite and at least the high-key total.")

    average_load = total / partition_count
    close_threshold = average_load * tolerance
    loads = [0.0] * partition_count
    is_open = [True] * partition_count
    assignments = {}

    # Descending key weight gives large keys first; ties are stable and reproducible.
    ordered_keys = sorted(counts.items(), key=lambda item: (-item[1], str(item[0])))

    for key, frequency in ordered_keys:
        open_partitions = [i for i, opened in enumerate(is_open) if opened]
        candidates = open_partitions or list(range(partition_count))

        # Greatest remaining capacity == smallest current used load.
        target = min(candidates, key=lambda i: (loads[i], i))
        assignments[key] = target
        loads[target] += frequency

        # W is represented as used load; close once the threshold is reached.
        if loads[target] >= close_threshold:
            is_open[target] = False

    return assignments, loads


def assign_low_weight_keys(
    low_keys,
    split_weights,
    tolerance=0.97,
    seed=42,
    total_weight=None
):
    """Algorithm 4: deterministic MurmurHash placement with collision probing.

    ``split_weights`` are the current used loads after Algorithm 3. A driver-side
    planning pass generates exactly one key -> partition mapping. The mapping is
    then reused/broadcast by Spark; executors must not independently mutate W or
    Tc, because task-local copies can otherwise assign the same key differently.

    First try MurmurHash3(key) % Np. If that split would exceed Wb, probe
    deterministic pseudo-random offsets D. The conflict table stores resolved
    key destinations. If every split is over the soft balance limit, fall back
    to the least-loaded split so every key still receives a valid destination.
    """
    partition_count = len(split_weights)
    if partition_count <= 0:
        raise ValueError("At least one partition is required.")
    if not (0 < tolerance <= 1):
        raise ValueError("tolerance must be in (0, 1].")

    loads = [float(value) for value in split_weights]
    if any((not math.isfinite(v)) or v < 0 for v in loads):
        raise ValueError("Initial partition loads must be finite and non-negative.")

    raw_items = list(low_keys.items()) if isinstance(low_keys, dict) else [
        (key, 1.0) for key in low_keys
    ]
    aggregated = {}
    for key, value in raw_items:
        frequency = float(value)
        if not math.isfinite(frequency) or frequency < 0:
            raise ValueError("Key frequencies must be finite and non-negative.")
        aggregated[key] = aggregated.get(key, 0.0) + frequency

    low_total = sum(aggregated.values())
    total = float(total_weight) if total_weight is not None else sum(loads) + low_total
    required_total = sum(loads) + low_total
    if not math.isfinite(total) or total + 1e-9 * max(1.0, abs(total)) < required_total:
        raise ValueError("total_weight must include the initial loads and all low-key weights.")

    average_load = total / partition_count
    balance_limit = average_load * tolerance

    # D is fixed for this plan and shared by all keys, making planning repeatable.
    rng = random.Random(seed)
    probe_offsets = list(range(1, partition_count))
    rng.shuffle(probe_offsets)

    assignments = {}
    conflict_table = {}
    ordered_items = sorted(aggregated.items(), key=lambda item: (-item[1], str(item[0])))

    for key, frequency in ordered_items:
        # Existing conflict-table entries are reused, not independently recomputed.
        if key in conflict_table:
            target = conflict_table[key]
            loads[target] += frequency
            assignments[key] = target
            continue

        hashed = murmurhash3_32(key) % partition_count
        target = None

        # Original MurmurHash destination is always checked first.
        candidate_order = [hashed] + [
            (hashed + offset) % partition_count for offset in probe_offsets
        ]
        for candidate in candidate_order:
            if loads[candidate] + frequency <= balance_limit + 1e-12:
                target = candidate
                break

        if target is None:
            # Soft limit cannot always be met (for example, a key may itself be
            # larger than the remaining capacity); use the least-loaded split.
            target = min(range(partition_count), key=lambda i: (loads[i], i))

        if target != hashed:
            conflict_table[key] = target

        assignments[key] = target
        loads[target] += frequency

    return assignments, loads, conflict_table


def build_partition_plan(
    estimated_counts,
    partition_count,
    sample_rate=0.03,
    high_weight_fraction=0.20,
    tolerance=0.92,
    seed=42
):
    """Build a deterministic complete key-to-partition plan.

    The input frequencies are already estimated by Algorithm 2. The sampling
    ratio is retained as metadata/compatibility input and is not applied twice.
    """
    if partition_count <= 0:
        raise ValueError("partition_count must be positive.")
    if not (0 < high_weight_fraction <= 1):
        raise ValueError("high_weight_fraction must be in (0, 1].")
    if not (0 < tolerance <= 1):
        raise ValueError("tolerance must be in (0, 1].")
    if not (0 < sample_rate <= 1):
        raise ValueError("sample_rate must be in (0, 1].")

    counts = {key: float(value) for key, value in estimated_counts.items()}
    if not counts:
        raise ValueError("estimated_counts cannot be empty.")
    if any((not math.isfinite(v)) or v < 0 for v in counts.values()):
        raise ValueError("Key frequencies must be finite and non-negative.")

    total_weight = sum(counts.values())
    ordered = sorted(counts.items(), key=lambda item: (-item[1], str(item[0])))
    high_count = max(1, math.ceil(len(ordered) * high_weight_fraction))
    high_items = ordered[:high_count]
    low_items = ordered[high_count:]

    high_map, high_loads = assign_high_weight_keys(
        dict(high_items),
        partition_count,
        sample_rate=sample_rate,
        tolerance=tolerance,
        total_weight=total_weight
    )

    low_map, final_loads, conflicts = assign_low_weight_keys(
        dict(low_items),
        high_loads,
        tolerance=min(0.99, max(0.95, tolerance)),
        seed=seed,
        total_weight=total_weight
    ) if low_items else ({}, list(high_loads), {})

    all_assignments = {**high_map, **low_map}
    if len(all_assignments) != len(counts):
        raise AssertionError("Partition plan does not contain exactly one assignment per key.")
    if any(not (0 <= partition < partition_count) for partition in all_assignments.values()):
        raise AssertionError("Partition plan contains an invalid partition id.")

    return {
        "partition_count": partition_count,
        "high_weight_assignments": high_map,
        "low_weight_assignments": low_map,
        "conflict_table": conflicts,
        "partition_weights": final_loads,
        "all_assignments": all_assignments,
        "total_estimated_weight": total_weight,
        "average_estimated_weight": total_weight / partition_count,
        "algorithm3_threshold": (total_weight / partition_count) * tolerance,
        "algorithm4_tolerance": min(0.99, max(0.95, tolerance)),
        "sample_rate_metadata": sample_rate
    }
