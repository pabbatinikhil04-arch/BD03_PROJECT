from pyspark.sql import SparkSession
from pyspark.sql.functions import count, col
import os

ROOT = "dataset/job-imdb/parquet_named"
OUT = "results/job/multijoin/safe_candidates"
os.makedirs(OUT, exist_ok=True)

spark = (SparkSession.builder
    .appName("BD03_Select_Safe_JOB_Join_Keys")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "10")
    .getOrCreate())

spark.sparkContext.setLogLevel("ERROR")

tables = ["cast_info", "movie_info", "movie_keyword", "movie_companies"]
counts = {}

for table in tables:
    print("Counting movie IDs:", table)
    counts[table] = (
        spark.read.parquet(f"{ROOT}/{table}")
        .groupBy("movie_id")
        .agg(count("*").alias(f"n_{table}"))
    )

three = (
    counts["cast_info"]
    .join(counts["movie_info"], "movie_id")
    .join(counts["movie_keyword"], "movie_id")
    .withColumn(
        "estimated_rows",
        col("n_cast_info") * col("n_movie_info") *
        col("n_movie_keyword")
    )
)

four = (
    three.join(counts["movie_companies"], "movie_id")
    .withColumn(
        "estimated_rows",
        col("n_cast_info") * col("n_movie_info") *
        col("n_movie_keyword") * col("n_movie_companies")
    )
)

for name, df in [("3way", three), ("4way", four)]:
    safe = (
        df.filter(col("estimated_rows") <= 10000)
        .orderBy(col("estimated_rows").desc())
        .limit(20)
    )

    print(f"\n===== SAFE {name.upper()} CANDIDATES =====")
    safe.show(20, truncate=False)

    safe.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(f"{OUT}/{name}")

print("\nSaved candidate lists to:", OUT)
spark.stop()
