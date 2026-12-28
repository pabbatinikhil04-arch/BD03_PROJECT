from src.bpag_r.bpag_r_core import build_partition_plan

counts = {
    f"key_{i}": (
        600 if i == 0 else
        500 if i == 1 else
        400 if i == 2 else
        300 if i == 3 else
        200 if i == 4 else
        50
    )
    for i in range(100)
}

P = 10
total = sum(counts.values())
average = total / P

plan = build_partition_plan(
    counts,
    partition_count=P,
    high_weight_fraction=0.20,
    tolerance=0.92,
    seed=42
)

loads = plan["partition_weights"]

print("Total records:", total)
print("Target average:", average)
print("Partition loads:", loads)
print("Maximum load:", max(loads))
print("Minimum load:", min(loads))
print("Maximum/average ratio:", round(max(loads) / average, 3))
print("Assigned keys:", len(plan["all_assignments"]))
print("Expected keys:", len(counts))
