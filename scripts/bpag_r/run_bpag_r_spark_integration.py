import csv
from pathlib import Path

from pyspark.sql import SparkSession
from src.bpag_r.bpag_r_core import build_partition_plan

P = 10
DATA = "data/dataset/zipf-1.0/store_sales.parquet"
COUNTS = "results/exact_key_counts/zipf-1.0"
OUTPUT = Path("results/bpag_r/bpag_r_spark_integration.csv")

spark = (
    SparkSession.builder
    .appName("BD03_BPAG_R_Spark_Integration")
    .master("local[*]")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

try:
    sales = spark.read.parquet(DATA).select("ss_customer_sk")
    frequency_df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(COUNTS)
        .select("ss_customer_sk", "key_count")
    )

    exact_counts = {
        int(row["ss_customer_sk"]): int(row["key_count"])
        for row in frequency_df.collect()
        if row["ss_customer_sk"] is not None
    }

    plan = build_partition_plan(
        exact_counts,
        partition_count=P,
        high_weight_fraction=0.20,
        tolerance=0.92,
        seed=42
    )

    mapping = {
        int(key): int(partition)
        for key, partition in plan["all_assignments"].items()
    }

    if set(mapping) != set(exact_counts):
        raise RuntimeError("BPAG-R mapping does not cover every exact key.")

    rows = (
        sales
        .where("ss_customer_sk IS NOT NULL")
        .rdd
        .map(lambda row: (int(row["ss_customer_sk"]), 1))
    )

    def route(key):
        return mapping[int(key)]

    partitioned = rows.partitionBy(P, route)

    loads = (
        partitioned
        .mapPartitionsWithIndex(
            lambda pid, iterator: [(pid, sum(value for _, value in iterator))]
        )
        .collect()
    )

    loads = dict(loads)
    loads = [loads.get(i, 0) for i in range(P)]

    total = sum(loads)
    expected = sum(exact_counts.values())
    average = total / P

    print("\n========== BPAG-R SPARK INTEGRATION ==========")
    print("Exact keys:", len(exact_counts))
    print("Mapped keys:", len(mapping))
    print("Expected records:", expected)
    print("Partitioned records:", total)
    print("Partition loads:", loads)
    print("Maximum/average:", round(max(loads) / average, 4))
    print("Empty partitions:", sum(x == 0 for x in loads))

    assert total == expected, "Record count mismatch."
    assert len(mapping) == len(exact_counts), "Key mapping mismatch."
    assert len(loads) == P

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["method", "partition", "records", "total_records"])
        for pid, count in enumerate(loads):
            writer.writerow(["BPAG_R", pid, count, total])

    print("VALIDATION: PASS")
    print("Saved:", OUTPUT)

finally:
    spark.stop()
