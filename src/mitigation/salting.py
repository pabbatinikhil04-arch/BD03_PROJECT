import sys
import time
import csv
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum,
    monotonically_increasing_id, pmod, lit
)

spark = (
    SparkSession.builder
    .appName("BD03-Salting-Mitigation")
    .master("spark://172.20.108.36:7077")
    .config("spark.driver.host", "172.20.108.36")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.shuffle.partitions", "10")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

base = "/home/nikhil/BD03_PROJECT/data/dataset"
cases = [
    "tpcds-sf1",
    "zipf-0.5",
    "zipf-1.0",
    "zipf-1.5",
    "zipf-2.0"
]

SALT_BUCKETS = 8

output = Path("results/mitigation/salting_timings.csv")
output.parent.mkdir(parents=True, exist_ok=True)

with output.open("w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow([
        "strategy", "dataset", "salt_buckets",
        "result_groups", "elapsed_seconds"
    ])

    for case in cases:
        print(f"\n========== {case} ==========")

        spark.sparkContext.setJobGroup(
            f"salting_{case}",
            f"salting dataset={case}",
            interruptOnCancel=True
        )

        sales = spark.read.parquet(
            f"{base}/{case}/store_sales.parquet"
        )
        customers = spark.read.parquet(
            f"{base}/tpcds-sf1/customer.parquet"
        )

        joined = (
            sales.join(
                customers,
                sales.ss_customer_sk == customers.c_customer_sk,
                "inner"
            )
            .select(
                customers.c_customer_sk.alias("customer_key")
            )
        )

        start = time.perf_counter()

        salted = (
            joined.withColumn(
                "salt",
                pmod(
                    monotonically_increasing_id(),
                    lit(SALT_BUCKETS)
                )
            )
        )

        partial = (
            salted.groupBy("customer_key", "salt")
            .agg(count("*").alias("partial_count"))
        )

        result = (
            partial.groupBy("customer_key")
            .agg(
                spark_sum("partial_count").alias("sales_rows")
            )
        )

        groups = result.count()
        elapsed = time.perf_counter() - start

        print("Result groups:", groups)
        print("Salt buckets:", SALT_BUCKETS)
        print("Elapsed seconds:", round(elapsed, 4))

        writer.writerow([
            "salting", case, SALT_BUCKETS,
            groups, round(elapsed, 4)
        ])
        f.flush()

spark.stop()
print(f"\nSaved: {output}")
