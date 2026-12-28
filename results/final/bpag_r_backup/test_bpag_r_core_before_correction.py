import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from src.bpag_r.bpag_r_core import (
    murmurhash3_32,
    step_size_sample,
    estimate_key_distribution,
    calculate_partition_count,
    build_partition_plan
)

print("\n========== TEST 1: MURMURHASH3 ==========")
h1 = murmurhash3_32("movie_100")
h2 = murmurhash3_32("movie_100")
print("Hash 1:", h1)
print("Hash 2:", h2)
assert h1 == h2
assert 0 <= h1 <= 0xffffffff
print("PASS")

print("\n========== TEST 2: STEP-SIZE SAMPLING ==========")
partitions = [
    ["A"] * 50 + ["B"] * 25 + ["C"] * 15 + ["D"] * 10,
    ["A"] * 40 + ["B"] * 30 + ["C"] * 20 + ["E"] * 10,
]
sampled, sample_count = step_size_sample(
    partitions,
    sample_rate=0.10,
    mu1=0.6,
    mu2=0.6,
    seed=42
)
print("Sample count:", sample_count)
print("Sampled frequencies:", sampled)
assert sample_count > 0
assert sum(sampled.values()) == sample_count
print("PASS")

print("\n========== TEST 3: FREQUENCY ESTIMATION ==========")
estimated = estimate_key_distribution(sampled, 0.10)
print("Estimated frequencies:", estimated)
assert all(v >= 0 for v in estimated.values())
print("PASS")

print("\n========== TEST 4: PARTITION COUNT ==========")
partition_info = calculate_partition_count(
    sampled_pair_count=10000,
    executor_cores=2,
    cluster_executors=2,
    max_key_frequency=1000
)
print(partition_info)
assert partition_info["partition_count"] > 0
print("PASS")

print("\n========== TEST 5: COMPLETE PARTITION PLAN ==========")
test_counts = {
    "movie_A": 5000,
    "movie_B": 3000,
    "movie_C": 2000,
    "movie_D": 1000,
    "movie_E": 500,
    "movie_F": 300,
    "movie_G": 200,
    "movie_H": 100,
}
plan = build_partition_plan(
    test_counts,
    partition_count=10,
    tolerance=0.92,
    seed=42
)
print("Partition count:", plan["partition_count"])
print("High-weight assignments:", plan["high_weight_assignments"])
print("Low-weight assignments:", plan["low_weight_assignments"])
print("Partition weights:", plan["partition_weights"])

assert len(plan["all_assignments"]) == len(test_counts)
assert all(
    0 <= p < 10 for p in plan["all_assignments"].values()
)
print("PASS")

print("\n========== ALL INITIAL SMOKE TESTS PASSED ==========")
