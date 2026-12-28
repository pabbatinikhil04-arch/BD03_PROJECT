from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from src.bpag_r.bpag_r_core import (
    murmurhash3_32,
    assign_high_weight_keys,
    assign_low_weight_keys,
    build_partition_plan,
)


def test_murmurhash3_standard_foo_vector():
    # MurmurHash3 x86_32, seed 0, UTF-8("foo")
    assert murmurhash3_32("foo", seed=0) == 0xF6A5C420


def test_algorithm3_assigns_each_high_key_once_and_preserves_weight():
    high = {"A": 45, "B": 35, "C": 20}
    mapping, loads = assign_high_weight_keys(
        high, partition_count=4, tolerance=0.90, total_weight=200
    )
    assert set(mapping) == set(high)
    assert all(0 <= p < 4 for p in mapping.values())
    assert abs(sum(loads) - sum(high.values())) < 1e-9
    assert len(loads) == 4


def test_algorithm3_is_deterministic_and_uses_remaining_capacity():
    high = {"A": 30, "B": 25, "C": 20, "D": 15}
    first = assign_high_weight_keys(high, 3, tolerance=0.92, total_weight=120)
    second = assign_high_weight_keys(high, 3, tolerance=0.92, total_weight=120)
    assert first == second
    # A and B should not both be forced onto the same partition while other
    # partitions are still open and have greater remaining capacity.
    assert first[0]["A"] != first[0]["B"]


def test_algorithm4_is_deterministic_and_accounts_for_every_low_key():
    low = {f"k{i}": 2 for i in range(30)}
    initial = [5.0, 0.0, 1.0, 0.0]
    first = assign_low_weight_keys(
        low, initial, tolerance=0.97, seed=123, total_weight=66
    )
    second = assign_low_weight_keys(
        low, initial, tolerance=0.97, seed=123, total_weight=66
    )
    assert first == second
    mapping, loads, conflicts = first
    assert set(mapping) == set(low)
    assert all(0 <= p < len(initial) for p in mapping.values())
    assert abs(sum(loads) - (sum(initial) + sum(low.values()))) < 1e-9
    assert set(conflicts).issubset(set(low))


def test_algorithm4_collision_routes_to_valid_partition():
    # Put all initial load on partition 0 and use a sufficiently high total
    # average so that the probe can find another partition under the limit.
    initial = [8.0, 0.0, 0.0, 0.0]
    low = {f"collision-key-{i}": 1.0 for i in range(20)}
    mapping, loads, conflicts = assign_low_weight_keys(
        low, initial, tolerance=0.97, seed=7, total_weight=40
    )
    assert all(0 <= p < 4 for p in mapping.values())
    assert any(mapping[k] != (murmurhash3_32(k) % 4) for k in low)
    assert conflicts
    assert abs(sum(loads) - 28.0) < 1e-9


def test_complete_plan_has_exactly_one_partition_per_key_and_conserves_weight():
    counts = {
        "key_A": 5000, "key_B": 3000, "key_C": 2000, "key_D": 1000,
        "key_E": 500, "key_F": 300, "key_G": 200, "key_H": 100,
    }
    plan = build_partition_plan(
        counts, partition_count=10, sample_rate=0.03,
        high_weight_fraction=0.25, tolerance=0.92, seed=42
    )
    assert set(plan["all_assignments"]) == set(counts)
    assert len(plan["all_assignments"]) == len(counts)
    assert all(0 <= p < 10 for p in plan["all_assignments"].values())
    assert abs(sum(plan["partition_weights"]) - sum(counts.values())) < 1e-6


def test_low_key_destination_is_a_single_driver_mapping():
    # The same key mapping is returned once and reused; routing does not
    # depend on task-local mutable weights during Spark execution.
    counts = {"H": 100, **{f"L{i}": 1 for i in range(20)}}
    plan1 = build_partition_plan(counts, 5, high_weight_fraction=0.05, seed=99)
    plan2 = build_partition_plan(counts, 5, high_weight_fraction=0.05, seed=99)
    assert plan1["all_assignments"] == plan2["all_assignments"]
