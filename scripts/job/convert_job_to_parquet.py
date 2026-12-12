
from pathlib import Path
from pyspark.sql import SparkSession

PROJECT = Path("/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT")
RAW = PROJECT / "dataset/job-imdb/raw"
OUTPUT = PROJECT / "dataset/job-imdb/parquet"

TABLES = [
    "title",
    "cast_info",
    "name",
    "role_type",
    "movie_info",
    "info_type",
    "movie_keyword",
    "keyword",
    "movie_companies",
    "company_name",
]

spark = (
    SparkSession.builder
    .appName("BD03_JOB_CSV_to_Parquet")
    .config("spark.sql.shuffle.partitions", "10")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

OUTPUT.mkdir(parents=True, exist_ok=True)

summary = []

for table in TABLES:
    source = RAW / f"{table}.csv"
    destination = OUTPUT / table

    print(f"\n========== PROCESSING {table} ==========")

    if not source.exists():
        print(f"ERROR: Missing file: {source}")
        continue

    df = (
        spark.read
        .option("header", "false")
        .option("inferSchema", "true")
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .csv(str(source))
    )

    row_count = df.count()

    df.write.mode("overwrite").parquet(str(destination))

    print(f"Rows: {row_count}")
    print(f"Columns: {len(df.columns)}")
    print(f"Saved: {destination}")

    summary.append((table, row_count, len(df.columns), "SUCCESS"))

summary_df = spark.createDataFrame(
    summary,
    ["table_name", "row_count", "column_count", "status"]
)

summary_df.coalesce(1).write.mode("overwrite").option(
    "header", "true"
).csv(str(PROJECT / "results/job/conversion_summary"))

print("\n========== CONVERSION SUMMARY ==========")
summary_df.show(truncate=False)

spark.stop()
