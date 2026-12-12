from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum

ROOT = "dataset/job-imdb/parquet_named"
OUT = "results/job/multijoin"

spark = (
    SparkSession.builder
    .appName("BD03_JOB_Multiway_Join_Benchmark")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

tables = {
    "cast_info": spark.read.parquet(f"{ROOT}/cast_info"),
    "movie_info": spark.read.parquet(f"{ROOT}/movie_info"),
    "movie_keyword": spark.read.parquet(f"{ROOT}/movie_keyword"),
    "movie_companies": spark.read.parquet(f"{ROOT}/movie_companies"),
}

# Count rows per movie_id before joining.
# This avoids materialising the potentially enormous raw join.
frequency = {}

for name, df in tables.items():
    frequency[name] = (
        df.groupBy("movie_id")
          .agg(count("*").alias(f"{name}_count"))
    )

experiments = [
    (
        "JOB_3WAY_CAST_INFO_MOVIE_INFO_MOVIE_KEYWORD",
        ["cast_info", "movie_info", "movie_keyword"]
    ),
    (
        "JOB_4WAY_CAST_INFO_MOVIE_INFO_MOVIE_KEYWORD_MOVIE_COMPANIES",
        ["cast_info", "movie_info", "movie_keyword", "movie_companies"]
    )
]

summary = []

for experiment_name, table_names in experiments:

    print(f"\n========== {experiment_name} ==========")

    joined = frequency[table_names[0]]

    for table_name in table_names[1:]:
        joined = joined.join(
            frequency[table_name],
            on="movie_id",
            how="inner"
        )

    # Number of original joined tuples represented by each movie_id.
    product = col(f"{table_names[0]}_count")

    for table_name in table_names[1:]:
        product = product * col(f"{table_name}_count")

    result = joined.withColumn(
        "estimated_join_rows",
        product
    )

    result = result.select(
        "movie_id",
        "estimated_join_rows"
    )

    total_join_rows = (
        result.agg(
            spark_sum("estimated_join_rows").alias("total")
        ).first()["total"]
    )

    common_movie_ids = result.count()

    print("Common movie IDs:", common_movie_ids)
    print("Equivalent raw join row count:", total_join_rows)

    result.orderBy(
        col("estimated_join_rows").desc()
    ).limit(100).coalesce(1).write.mode(
        "overwrite"
    ).option(
        "header", True
    ).csv(f"{OUT}/{experiment_name}")

    summary.append(
        (experiment_name, len(table_names),
         common_movie_ids, int(total_join_rows or 0))
    )

summary_df = spark.createDataFrame(
    summary,
    ["experiment", "join_width", "common_movie_ids",
     "equivalent_join_rows"]
)

summary_df.coalesce(1).write.mode(
    "overwrite"
).option(
    "header", True
).csv(f"{OUT}/summary")

summary_df.show(truncate=False)

spark.stop()

print("\nJOB MULTI-WAY BENCHMARK COMPLETED.")
