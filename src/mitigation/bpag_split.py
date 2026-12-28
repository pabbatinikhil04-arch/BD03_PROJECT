import time
import math
import csv
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum,
    ceil, least, greatest,
    lit, pmod, monotonically_increasing_id
)

BASE = "data/dataset"
COUNT_BASE = "results/exact_key_counts"
PARTITIONS = 10

spark = (
    SparkSession.builder
    .appName("BD03_BPAG_Style_SplitPartition")
    .master("spark://172.20.108.36:7077")
    .config("spark.driver.host", "172.20.108.36")
    .config("spark.executor.cores", "2")
    .config("spark.executor.memory", "2g")
    .config("spark.sql.shuffle.partitions", str(PARTITIONS))
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

datasets = [
    "tpcds-sf1",
    "zipf-0.5",
    "zipf-1.0",
    "zipf-1.5",
    "zipf-2.0"
]

output_file = Path("results/mitigation/bpag_split_timings.csv")
output_file.parent.mkdir(parents=True, exist_ok=True)

results = []

for case in datasets:
    print(f"\n========== {case} ==========")
    spark.sparkContext.setJobGroup(
        f"bpag_{case}",
        f"BPAG dataset={case}",
        interruptOnCancel=True
    )

    sales = spark.read.parquet(
        f"{BASE}/{case}/store_sales.parquet"
    )

    customers = spark.read.parquet(
        f"{BASE}/tpcds-sf1/customer.parquet"
    )

    frequencies = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(f"{COUNT_BASE}/{case}/")
    )

    # Calculate the average target load per partition.
    total_rows = frequencies.agg(
        spark_sum("key_count")
    ).first()[0]

    target_rows = max(1, math.ceil(total_rows / PARTITIONS))

    start = time.perf_counter()

    # Attach exact frequency information to each sales row.
    sales_with_frequency = (
        sales.join(
            frequencies,
            sales.ss_customer_sk == frequencies.ss_customer_sk,
            "inner"
        )
        .select(sales["*"], frequencies["key_count"])
    )

    # Allocate more subpartitions to high-frequency keys.
    sales_split = (
        sales_with_frequency
        .withColumn(
            "split_count",
            greatest(
                lit(1),
                least(
                    lit(PARTITIONS),
                    ceil(col("key_count") / lit(target_rows)).cast("int")
                )
            )
        )
        .withColumn(
            "salt",
            pmod(
                monotonically_increasing_id(),
                col("split_count")
            )
        )
    )

    # Join with the customer dimension.
    joined = sales_split.join(
        customers,
        sales_split.ss_customer_sk == customers.c_customer_sk,
        "inner"
    )

    # First aggregation: process each key's subpartitions.
    partial = (
        joined.groupBy(
            customers.c_customer_sk.alias("customer_key"),
            col("salt")
        )
        .agg(count("*").alias("partial_count"))
    )

    # Second aggregation: combine partial results.
    final_result = (
        partial.groupBy("customer_key")
        .agg(spark_sum("partial_count").alias("sales_rows"))
    )

    groups = final_result.count()
    elapsed = time.perf_counter() - start

    # Validate every aggregated value against the original query.
    reference = (
        sales.join(
            customers,
            sales.ss_customer_sk == customers.c_customer_sk,
            "inner"
        )
        .groupBy(
            customers.c_customer_sk.alias("customer_key")
        )
        .agg(count("*").alias("sales_rows"))
    )

    mismatches = (
        final_result.exceptAll(reference).count()
        + reference.exceptAll(final_result).count()
    )

    print("Exact result mismatches:", mismatches)

    print("Target rows per partition:", target_rows)
    print("Result groups:", groups)
    print("Elapsed seconds:", round(elapsed, 4))

    results.append([
        "bpag_style_split",
        case,
        groups,
        round(elapsed, 4),
        PARTITIONS,
        mismatches
    ])

with open(output_file, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow([
        "strategy",
        "dataset",
        "result_groups",
        "elapsed_seconds",
        "partitions",
        "correctness_mismatches"
    ])
    writer.writerows(results)

print("\nSaved:", output_file)

spark.stop()
