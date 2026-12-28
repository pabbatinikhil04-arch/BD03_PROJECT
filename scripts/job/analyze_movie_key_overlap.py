
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, desc

BASE = "dataset/job-imdb/parquet_named"
OUT = "results/job/profile/movie_key_overlap"

spark = (
    SparkSession.builder
    .appName("BD03_JOB_Movie_Key_Overlap")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "10")
    .getOrCreate()
)

tables = ["cast_info", "movie_info", "movie_keyword", "movie_companies"]

frequency_dfs = {}

for table in tables:
    df = spark.read.parquet(f"{BASE}/{table}")

    frequencies = (
        df.groupBy("movie_id")
        .agg(count("*").alias(f"{table}_frequency"))
    )

    frequency_dfs[table] = frequencies

# Compare repeated movie IDs across fact tables.
pairs = [
    ("cast_info", "movie_info"),
    ("cast_info", "movie_keyword"),
    ("cast_info", "movie_companies"),
    ("movie_info", "movie_keyword"),
]

for left, right in pairs:
    print(f"\n========== {left} vs {right} ==========")

    joined = (
        frequency_dfs[left]
        .join(frequency_dfs[right], "movie_id", "inner")
    )

    print("Common movie IDs:", joined.count())

    print("Top common movie IDs:")
    joined.orderBy(
        col(f"{left}_frequency").desc(),
        col(f"{right}_frequency").desc()
    ).show(20, truncate=False)

    joined.orderBy(
        col(f"{left}_frequency").desc()
    ).limit(100).coalesce(1).write.mode(
        "overwrite"
    ).option("header", True).csv(
        f"{OUT}/{left}_{right}"
    )

spark.stop()
print("\nMOVIE KEY OVERLAP ANALYSIS COMPLETED.")

