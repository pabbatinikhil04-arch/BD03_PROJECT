from pyspark.sql import SparkSession
from pyspark.sql.functions import count
import time, csv, os, statistics

ROOT = "dataset/job-imdb/parquet_named"
OUT = "results/job/aggregation"
os.makedirs(OUT, exist_ok=True)

spark = (SparkSession.builder
    .appName("BD03_JOB_Repeat_Aggregations")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "10")
    .getOrCreate())

spark.sparkContext.setLogLevel("ERROR")

workloads = [
    ("movie_info", "info_type_id"),
    ("movie_companies", "company_id"),
    ("movie_keyword", "keyword_id")
]

raw = []

for table, key in workloads:
    df = spark.read.parquet(f"{ROOT}/{table}")

    query = df.groupBy(key).agg(count("*").alias("record_count"))

    print(f"\n===== {table} GROUP BY {key} =====")

    # One warm-up
    query.count()
    print("Warm-up completed")

    # Five measured runs
    times = []
    for run in range(1, 6):
        start = time.perf_counter()
        query.count()
        elapsed = time.perf_counter() - start
        times.append(elapsed)
        raw.append([table, key, run, round(elapsed, 4)])
        print(f"Run {run}: {elapsed:.4f} seconds")

    print("Median:", round(statistics.median(times), 4))
    print("IQR:", round(
        statistics.quantiles(times, n=4)[2] -
        statistics.quantiles(times, n=4)[0], 4))

with open(f"{OUT}/job_aggregation_repeat_runs.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["table", "group_key", "run", "execution_time_sec"])
    writer.writerows(raw)

print("\nSaved:", f"{OUT}/job_aggregation_repeat_runs.csv")
spark.stop()
