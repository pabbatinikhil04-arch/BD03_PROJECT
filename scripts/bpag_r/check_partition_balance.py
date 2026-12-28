from src.bpag_r.bpag_r_core import build_partition_plan

counts = {
    "movie_A": 5000,
    "movie_B": 3000,
    "movie_C": 2000,
    "movie_D": 1000,
    "movie_E": 500,
    "movie_F": 300,
    "movie_G": 200,
    "movie_H": 100,
}

P = 10

plan = build_partition_plan(
    counts,
    partition_count=P,
    high_weight_fraction=0.5,
    tolerance=0.92,
    seed=42
)

assignments = plan["all_assignments"]
loads = plan["partition_weights"]

# Recalculate loads independently from key assignments.
calculated = [0.0] * P
for key, partition in assignments.items():
    calculated[partition] += float(counts[key])

print("Assignments:", assignments)
print("Reported partition loads:", loads)
print("Recalculated partition loads:", calculated)
print("Total input:", sum(counts.values()))
print("Total assigned:", sum(calculated))
print("Minimum load:", min(calculated))
print("Maximum load:", max(calculated))
print("Empty partitions:", sum(x == 0 for x in calculated))

assert len(assignments) == len(counts), "Missing key assignments"
assert all(0 <= p < P for p in assignments.values()), "Invalid partition ID"
assert abs(sum(calculated) - sum(counts.values())) < 0.001, "Load total mismatch"
assert all(abs(a - b) < 0.001 for a, b in zip(loads, calculated)), "Reported loads do not match assignments"

print("\nPARTITION ASSIGNMENT VALIDATION: PASS")
