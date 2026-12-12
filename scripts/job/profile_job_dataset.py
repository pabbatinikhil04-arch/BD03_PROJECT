
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, countDistinct, max as spark_max,
    avg, desc
)
import os

BASE = "dataset/job-imdb/parquet_named"
OUT = "results/job/profile"

os.makedirs(OUT, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("BD03_JOB_Dataset_Profiling")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "10")
    .getOrCreate()
)

tables = [
    "title", "cast_info", "name", "role_type",
    "movie_info", "info_type", "movie_keyword",
    "keyword", "movie_companies", "company_name"
]

summary = []

for table in tables:
    path = f"{BASE}/{table}"
    print(f"\n========== {table.upper()} ==========")

    df = spark.read.parquet(path)
    rows = df.count()

    print("Rows:", rows)
    print("Columns:", df.columns)
    df.printSchema()

    summary.append((table, rows, len(df.columns)))

summary_df = spark.createDataFrame(
    summary, ["table_name", "row_count", "column_count"]
)

summary_df.coalesce(1).write.mode("overwrite").option(
    "header", True
).csv(f"{OUT}/table_summary")

# Profile important join-key frequencies.
join_keys = {
    "cast_info": ["movie_id", "person_id"],
    "movie_info": ["movie_id", "info_type_id"],
    "movie_keyword": ["movie_id", "keyword_id"],
    "movie_companies": ["movie_id", "company_id"],
    "title": ["id"],
    "name": ["id"],
    "keyword": ["id"],
    "company_name": ["id"],
}

for table, keys in join_keys.items():
    df = spark.read.parquet(f"{BASE}/{table}")

    for key in keys:
        print(f"\n========== {table}.{key} ==========")

        stats = df.groupBy(key).agg(
            count("*").alias("frequency")
        )

        stats_summary = stats.agg(
            count("*").alias("distinct_keys"),
            spark_max("frequency").alias("max_frequency"),
            avg("frequency").alias("average_frequency")
        )

        stats_summary.show(truncate=False)

        stats.orderBy(desc("frequency")).limit(20).coalesce(1).write.mode(
            "overwrite"
        ).option("header", True).csv(
            f"{OUT}/top_keys_{table}_{key}"
        )

spark.stop()
print("\nJOB DATASET PROFILING COMPLETED.")
