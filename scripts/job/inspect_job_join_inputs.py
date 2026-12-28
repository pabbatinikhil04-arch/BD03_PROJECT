from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum

ROOT = "dataset/job-imdb/parquet_named"

spark = (
    SparkSession.builder
    .appName("BD03_JOB_Join_Input_Inspection")
    .config("spark.sql.shuffle.partitions", "10")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

tables = [
    "cast_info",
    "movie_info",
    "movie_keyword",
    "movie_companies"
]

for name in tables:
    print("\n" + "=" * 65)
    print("TABLE:", name)
    print("=" * 65)

    df = spark.read.parquet(f"{ROOT}/{name}")

    print("SCHEMA:")
    df.printSchema()

    print("TOTAL ROWS:", df.count())

    if "movie_id" in df.columns:
        print(
            "NULL movie_id ROWS:",
            df.filter(col("movie_id").isNull()).count()
        )

        print(
            "DISTINCT movie_id:",
            df.select("movie_id").distinct().count()
        )

spark.stop()
print("\nJOB JOIN INPUT INSPECTION COMPLETED.")
