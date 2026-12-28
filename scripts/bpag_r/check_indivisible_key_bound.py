import csv
from pathlib import Path

from pyspark.sql import SparkSession
from src.bpag_r.bpag_r_core import build_partition_plan

P = 10
COUNTS = "results/exact_key_counts/zipf-1.0"
OUT = Path("results/bpag_r/indivisible_key_lower_bound.csv")

spark = (
    SparkSession.builder
    .appName("BD03_BPAG_R_Indivisible_Key_Bound")
    .master("local[*]")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

cases = {
    "synthetic_single_heavy": {
        "HOT_KEY": 9000,
        **{f"K{i}": 100 for i in range(10)}
    },
    "synthetic_two_heavy": {
        "HOT_A": 6000,
        "HOT_B": 3000,
        **{f"K{i}": 100 for i in range(10)}
    },
    "synthetic_balanced": {
        **{f"K{i}": 1000 for i in range(20)}
    }
}

try:
    # Read the entire exact-count directory, including its part CSV files.
    frequency_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(COUNTS)
    )

    print("Exact-count columns:", frequency_df.columns)

    required = {"ss_customer_sk", "key_count"}
    if not required.issubset(set(frequency_df.columns)):
        raise ValueError(
            f"Expected columns {required}; found {frequency_df.columns}"
        )

    actual_counts = {
        int(row["ss_customer_sk"]): int(row["key_count"])
        for row in frequency_df.collect()
        if row["ss_customer_sk"] is not None
        and row["key_count"] is not None
    }

    if not actual_counts:
        raise ValueError("No valid exact key counts were loaded.")

    cases["zipf-1.0"] = actual_counts

    results = []

    for name, counts in cases.items():
        plan = build_partition_plan(
            counts,
            partition_count=P,
            high_weight_fraction=0.20,
            tolerance=0.92,
            seed=42
        )

        loads = plan["partition_weights"]
        total = sum(counts.values())
        average = total / P
        maximum_key = max(counts.values())

        theoretical_bound = max(maximum_key, average) / average
        observed_ratio = max(loads) / average

        difference = observed_ratio - theoretical_bound

        results.append([
            name,
            len(counts),
            total,
            maximum_key,
            round(average, 4),
            round(theoretical_bound, 4),
            round(observed_ratio, 4),
            round(difference, 4)
        ])

        print(f"\n========== {name} ==========")
        print("Distinct keys:", len(counts))
        print("Total records:", total)
        print("Maximum individual key:", maximum_key)
        print("Average partition target:", round(average, 2))
        print("Theoretical lower bound:", round(theoretical_bound, 4))
        print("Observed maximum/average:", round(observed_ratio, 4))
        print("Difference from lower bound:", round(difference, 4))

    OUT.parent.mkdir(parents=True, exist_ok=True)

    with OUT.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "dataset",
            "distinct_keys",
            "total_records",
            "maximum_key_frequency",
            "average_target",
            "theoretical_lower_bound",
            "observed_ratio",
            "difference_from_lower_bound"
        ])
        writer.writerows(results)

    print("\nLOWER-BOUND ANALYSIS COMPLETED")
    print("Saved:", OUT)

finally:
    spark.stop()
