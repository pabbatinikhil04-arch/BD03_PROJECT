from pyspark.sql import SparkSession

ROOT = "dataset/job-imdb/parquet_named"

spark = (SparkSession.builder
    .appName("JOB_Schema_Report")
    .master("local[*]")
    .getOrCreate())

spark.sparkContext.setLogLevel("ERROR")

tables = [
    "cast_info", "movie_info", "movie_keyword",
    "movie_companies", "title", "name",
    "company_name", "keyword", "info_type"
]

for table in tables:
    print(f"\n===== {table} =====")
    try:
        df = spark.read.parquet(f"{ROOT}/{table}")
        print("COLUMNS:", ", ".join(df.columns))
    except Exception as e:
        print("NOT AVAILABLE:", str(e).splitlines()[0])

spark.stop()
