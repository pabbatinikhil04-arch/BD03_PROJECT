import csv
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import count, col, broadcast

spark = (
    SparkSession.builder
    .appName("BD03-Broadcast-Mitigation")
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
    "tpcds-sf1", "zipf-0.5", "zipf-1.0",
    "zipf-1.5", "zipf-2.0"
]

output = Path("results/mitigation/broadcast_timings.csv")

with output.open("w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow([
        "strategy", "dataset", "result_groups", "elapsed_seconds"
    ])

    for case in cases:
        print(f"\n========== {case} ==========")

        spark.sparkContext.setJobGroup(
            f"broadcast_{case}",
            f"broadcast dataset={case}",
            interruptOnCancel=True
        )

        sales = spark.read.parquet(
            f"{base}/{case}/store_sales.parquet"
        )
        customers = spark.read.parquet(
            f"{base}/tpcds-sf1/customer.parquet"
        )

        start = time.perf_counter()

        joined = (
            sales.join(
                broadcast(customers),
                sales.ss_customer_sk == customers.c_customer_sk,
                "inner"
            )
        )

        result = (
            joined.groupBy(
                customers.c_customer_sk.alias("customer_key")
            )
            .agg(count("*").alias("sales_rows"))
        )

        print("\n--- PHYSICAL EXECUTION PLAN ---")
        result.explain("formatted")
        groups = result.count()
        elapsed = time.perf_counter() - start

        print("Result groups:", groups)
        print("Elapsed seconds:", round(elapsed, 4))

        writer.writerow([
            "broadcast", case, groups, round(elapsed, 4)
        ])
        f.flush()

spark.stop()
print(f"\nSaved: {output}")
