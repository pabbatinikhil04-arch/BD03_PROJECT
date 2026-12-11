import sys
import csv
import time
from pathlib import Path
from pyspark.sql import SparkSession

if len(sys.argv) != 2 or sys.argv[1] not in ("no_change", "aqe"):
    raise SystemExit("Usage: spark-submit benchmark_baseline.py no_change|aqe")

mode = sys.argv[1]
aqe = "true" if mode == "aqe" else "false"

spark = (
    SparkSession.builder
    .appName(f"BD03-{mode}-Performance")
    .master("spark://172.20.108.36:7077")
    .config("spark.driver.host", "172.20.108.36")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.shuffle.partitions", "10")
    .config("spark.sql.adaptive.enabled", aqe)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

base = "/home/nikhil/BD03_PROJECT/data/dataset"
cases = ["tpcds-sf1", "zipf-0.5", "zipf-1.0", "zipf-1.5", "zipf-2.0"]

output = Path(f"results/baselines/{mode}_timings.csv")
output.parent.mkdir(parents=True, exist_ok=True)

with output.open("w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["mode", "dataset", "result_groups", "elapsed_seconds"])

    for case in cases:
        sales = spark.read.parquet(
            f"{base}/{case}/store_sales.parquet"
        )
        customer = spark.read.parquet(
            f"{base}/tpcds-sf1/customer.parquet"
        )

        sales.createOrReplaceTempView("store_sales")
        customer.createOrReplaceTempView("customer")

        query = spark.sql("""
            SELECT c.c_customer_sk AS customer_key,
                   COUNT(*) AS sales_rows
            FROM store_sales s
            JOIN customer c
              ON s.ss_customer_sk = c.c_customer_sk
            GROUP BY c.c_customer_sk
        """)

        start = time.perf_counter()
        groups = query.count()
        elapsed = time.perf_counter() - start

        writer.writerow([mode, case, groups, round(elapsed, 4)])
        f.flush()

        print(f"{mode} | {case} | groups={groups} | seconds={elapsed:.4f}")

spark.stop()
print(f"Saved results to: {output}")
