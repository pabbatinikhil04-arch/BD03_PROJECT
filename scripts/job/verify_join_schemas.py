from pyspark.sql import SparkSession

BASE = "dataset/job-imdb/parquet_named"

spark = (
    SparkSession.builder
    .appName("BD03_JOB_Join_Schema_Verification")
    .getOrCreate()
)

tables = [
    "cast_info",
    "movie_info",
    "movie_keyword",
    "movie_companies"
]

for table in tables:
    print(f"\n========== {table} ==========")

    df = spark.read.parquet(f"{BASE}/{table}")

    print("Columns:", df.columns)
    df.select("movie_id").printSchema()

    print("Total rows:", df.count())
    print("Null movie_id rows:", df.filter("movie_id IS NULL").count())
    print("Distinct movie IDs:", df.select("movie_id").distinct().count())

spark.stop()
