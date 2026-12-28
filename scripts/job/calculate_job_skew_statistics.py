
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum, max as spark_max,
    avg, percentile_approx, pow
)
from functools import reduce
import os

BASE = "dataset/job-imdb/parquet_named"
OUT = "results/job/profile/job_skew_statistics"

spark = (
    SparkSession.builder
    .appName("BD03_JOB_Exact_Skew_Statistics")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "10")
    .getOrCreate()
)

targets = {
    "cast_info": ["movie_id", "person_id"],
    "movie_info": ["movie_id", "info_type_id"],
    "movie_keyword": ["movie_id", "keyword_id"],
    "movie_companies": ["movie_id", "company_id"],
}

results = []

for table, keys in targets.items():
    df = spark.read.parquet(f"{BASE}/{table}")

    for key in keys:
        print(f"\nProfiling {table}.{key}")

        frequencies = (
            df.groupBy(key)
            .count()
            .withColumnRenamed("count", "frequency")
        )

        total_rows = df.count()
        distinct_keys = frequencies.count()

        stats = frequencies.agg(
            spark_max("frequency").alias("max_frequency"),
            avg("frequency").alias("avg_frequency"),
            percentile_approx("frequency", 0.50, 10000).alias("p50"),
            percentile_approx("frequency", 0.95, 10000).alias("p95"),
            percentile_approx("frequency", 0.99, 10000).alias("p99"),
            spark_sum(
                pow(col("frequency") / total_rows, 2)
            ).alias("hhi")
        ).first()

        top20_rows = (
            frequencies.orderBy(col("frequency").desc())
            .limit(20)
            .agg(spark_sum("frequency").alias("top20_rows"))
            .first()["top20_rows"]
        )

        heavy_count = frequencies.filter(
            col("frequency") > total_rows * 0.01
        ).count()

        top1 = stats["max_frequency"]

        results.append((
            table,
            key,
            total_rows,
            distinct_keys,
            int(top1),
            float(stats["avg_frequency"]),
            int(stats["p50"]),
            int(stats["p95"]),
            int(stats["p99"]),
            float(top1 / total_rows),
            float(top20_rows / total_rows),
            float(stats["hhi"]),
            heavy_count
        ))

result_df = spark.createDataFrame(
    results,
    [
        "table_name", "join_key", "total_rows", "distinct_keys",
        "max_frequency", "average_frequency", "p50", "p95", "p99",
        "top1_share", "top20_share", "hhi",
        "keys_above_1pct"
    ]
)

result_df.orderBy(col("hhi").desc()).show(50, truncate=False)

result_df.coalesce(1).write.mode("overwrite").option(
    "header", True
).csv(OUT)

print("Saved exact JOB skew statistics to:", OUT)

spark.stop()
