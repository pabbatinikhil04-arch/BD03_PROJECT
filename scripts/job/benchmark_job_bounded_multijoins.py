from pyspark.sql import SparkSession
from pyspark.sql.functions import count, sum as spark_sum
import time, csv, os, statistics

ROOT = "dataset/job-imdb/parquet_named"
CAND = "results/job/multijoin/safe_candidates"
OUT = os.environ.get("JOB_BOUNDED_OUT", "results/job/multijoin/actual_benchmarks")
os.makedirs(OUT, exist_ok=True)

spark = (SparkSession.builder
    .appName("BD03_JOB_Bounded_Multiway_Joins")
    .master(os.environ.get("JOB_SPARK_MASTER", "local[4]"))
    .config("spark.sql.shuffle.partitions", "10")
    .getOrCreate())

spark.sparkContext.setLogLevel("ERROR")

tables = [
    "cast_info",
    "movie_info",
    "movie_keyword",
    "movie_companies"
]

dfs = {
    t: spark.read.parquet(f"{ROOT}/{t}")
    for t in tables
}

results = []

for kind, selected_tables in [
    ("3way", ["cast_info", "movie_info", "movie_keyword"]),
    ("4way", tables)
]:
    candidate = (
        spark.read.option("header", True)
        .csv(f"{CAND}/{kind}")
    )

    ids = [
        int(row.movie_id)
        for row in candidate.select("movie_id").limit(10).collect()
    ]

    print(f"\n===== {kind.upper()} JOIN =====")
    print("Selected movie IDs:", ids)

    filtered = {
        t: dfs[t].filter(dfs[t].movie_id.isin(ids))
        for t in selected_tables
    }

    joined = filtered[selected_tables[0]]

    for table in selected_tables[1:]:
        joined = joined.join(filtered[table], "movie_id", "inner")

    aggregated = joined.groupBy("movie_id").agg(
        count("*").alias("joined_rows")
    )

    # Warm-up
    aggregated.count()
    print("Warm-up completed")

    # Five measured runs
    times = []

    for run in range(1, 6):
        start = time.perf_counter()
        aggregated.count()
        elapsed = time.perf_counter() - start
        times.append(elapsed)

        results.append([
            kind, run, len(ids), round(elapsed, 4)
        ])

        print(f"Run {run}: {elapsed:.4f} seconds")

    print("Median:", round(statistics.median(times), 4))

    print("Per-movie actual joined row counts:")
    aggregated.orderBy("movie_id").show(10, truncate=False)

with open(f"{OUT}/job_bounded_multijoin_timings.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow([
        "join_type", "run", "selected_movie_ids", "execution_time_sec"
    ])
    writer.writerows(results)

print("\nSaved:", f"{OUT}/job_bounded_multijoin_timings.csv")

spark.stop()
