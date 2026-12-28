#!/usr/bin/env python3
"""Apply the reviewed Algorithm 3/4 correction to src/bpag_r/bpag_r_core.py.

Run from the BD03 project root:
    python3 apply_bpag_r_algorithms_3_4_fix.py

The script preserves the existing hashing, sampling, estimation, and partition-count
functions. It backs up the original core file before replacing the Algorithm 3/4
and partition-plan functions.
"""
from pathlib import Path
import sys

ROOT = Path.cwd()
CORE = ROOT / "src" / "bpag_r" / "bpag_r_core.py"
BACKUP = ROOT / "backups" / "bpag_r" / "bpag_r_core_before_algorithm34_fix.py"

if not CORE.is_file():
    sys.exit(
        "ERROR: src/bpag_r/bpag_r_core.py was not found. "
        "Run this script from the BD03 project root."
    )

source = CORE.read_text(encoding="utf-8")
marker = "def assign_high_weight_keys("
if marker not in source:
    sys.exit(f"ERROR: expected function marker {marker!r} was not found; no changes made.")
if "ALGORITHM_3_4_DRIVER_PLAN_FIX" in source:
    sys.exit("The Algorithm 3/4 fix is already present; no changes made.")

BACKUP.parent.mkdir(parents=True, exist_ok=True)
if not BACKUP.exists():
    BACKUP.write_text(source, encoding="utf-8")
    print(f"Backup created: {BACKUP}")
else:
    print(f"Existing fix-backup preserved: {BACKUP}")

prefix = source.split(marker, 1)[0]
replacement = r'''# ALGORITHM_3_4_DRIVER_PLAN_FIX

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
'''

CORE.write_text(prefix + replacement, encoding="utf-8")
print(f"UPDATED: {CORE}")
print("Preserved existing MurmurHash3, sampling, frequency-estimation, and partition-count functions.")
print("Replaced Algorithm 3, Algorithm 4, and build_partition_plan.")
