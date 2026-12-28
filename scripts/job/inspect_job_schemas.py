from pyspark.sql import SparkSession

ROOT = "dataset/job-imdb/parquet_named"

spark = (
    SparkSession.builder
    .appName("BD03_JOB_Schema_Inspection")
    .master("local[*]")
    .getOrCreate()
)

tables = [
    "cast_info",
    "movie_info",
    "movie_keyword",
    "movie_companies",
    "title",
    "name",
    "company_name",
    "keyword",
    "info_type"
]

for table in tables:
    print(f"\n========== {table.upper()} ==========")

    try:
        df = spark.read.parquet(f"{ROOT}/{table}")
        print("Columns:", df.columns)
        df.printSchema()
        print("Rows:", df.count())
    except Exception as e:
        print("NOT AVAILABLE:", str(e).splitlines()[0])

spark.stop()
