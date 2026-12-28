from pyspark.sql import SparkSession, functions as F
from functools import reduce
import os

BASE = "dataset/job-imdb/parquet_named"
OUT = "results/job/join_size_estimates"

spark = (
    SparkSession.builder
    .appName("BD03_JOB_Join_Size_Estimation")
    .config("spark.sql.shuffle.partitions", "20")
    .getOrCreate()
)

tables = [
    "cast_info",
    "movie_info",
    "movie_keyword",
    "movie_companies"
]

# Build exact frequency distribution for each table.
freq = {}

for table in tables:
    print(f"\nProfiling {table}...")

    df = spark.read.parquet(f"{BASE}/{table}")

    freq[table] = (
        df.groupBy("movie_id")
          .agg(F.count("*").alias(f"{table}_freq"))
    )

    print("Distinct keys:", freq[table].count())

# Estimate cardinality of inner joins by multiplying
# frequencies for each common movie_id.
experiments = [
    ["cast_info", "movie_info"],
    ["cast_info", "movie_keyword"],
    ["cast_info", "movie_companies"],
    ["cast_info", "movie_info", "movie_keyword"],
    ["cast_info", "movie_info", "movie_companies"],
    ["cast_info", "movie_keyword", "movie_companies"],
    ["cast_info", "movie_info", "movie_keyword", "movie_companies"]
]

results = []

for group in experiments:
    print(f"\nEstimating: {' + '.join(group)}")

    joined = reduce(
        lambda left, right: left.join(right, "movie_id", "inner"),
        [freq[t] for t in group]
    )

    product = reduce(
        lambda a, b: a * b,
        [F.col(f"{t}_freq") for t in group]
    )

    estimate = (
        joined.agg(F.sum(product).alias("estimated_join_rows"))
        .first()["estimated_join_rows"]
    )

    common_keys = joined.count()

    results.append((
        " + ".join(group),
        len(group),
        common_keys,
        int(estimate or 0)
    ))

    print("Common movie IDs:", common_keys)
    print("Estimated join rows:", estimate)

result_df = spark.createDataFrame(
    results,
    ["join_tables", "join_width", "common_movie_ids",
     "estimated_join_rows"]
)

result_df.coalesce(1).write.mode("overwrite").option(
    "header", True
).csv(OUT)

result_df.show(truncate=False)

spark.stop()
print("\nJOB JOIN-SIZE ESTIMATION COMPLETED.")
