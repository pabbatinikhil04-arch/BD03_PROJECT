
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when

PROJECT = Path("/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT")
SOURCE = PROJECT / "dataset/job-imdb/parquet"
OUTPUT = PROJECT / "dataset/job-imdb/parquet_named"

SCHEMAS = {
    "title": [
        "id", "title", "imdb_index", "kind_id", "production_year",
        "imdb_id", "phonetic_code", "episode_of_id", "season_nr",
        "episode_nr", "series_years", "md5sum"
    ],
    "cast_info": [
        "id", "person_id", "movie_id", "person_role_id",
        "note", "nr_order", "role_id"
    ],
    "name": [
        "id", "name", "imdb_index", "imdb_id", "gender",
        "name_pcode_cf", "name_pcode_nf", "surname_pcode", "md5sum"
    ],
    "role_type": ["id", "role"],
    "movie_info": ["id", "movie_id", "info_type_id", "info", "note"],
    "info_type": ["id", "info"],
    "movie_keyword": ["id", "movie_id", "keyword_id"],
    "keyword": ["id", "keyword", "phonetic_code"],
    "movie_companies": [
        "id", "movie_id", "company_id", "company_type_id", "note"
    ],
    "company_name": [
        "id", "name", "country_code", "imdb_id",
        "name_pcode_nf", "name_pcode_sf", "md5sum"
    ],
}

spark = (
    SparkSession.builder
    .appName("BD03_JOB_Schema_Validation")
    .master("local[2]")
    .config("spark.driver.memory", "3g")
    .config("spark.sql.shuffle.partitions", "10")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

summary = []

for table, expected_columns in SCHEMAS.items():
    print(f"\n========== {table} ==========")

    df = spark.read.parquet(str(SOURCE / table))

    if len(df.columns) != len(expected_columns):
        raise ValueError(
            f"{table}: Expected {len(expected_columns)} columns, "
            f"found {len(df.columns)}"
        )

    df = df.toDF(*expected_columns)

    # Preserve inferred data types; validate them separately.
    df.write.mode("overwrite").parquet(str(OUTPUT / table))

    print("Columns:", df.columns)
    df.printSchema()

    key_columns = {
        "title": ["id"],
        "cast_info": ["id", "movie_id", "person_id"],
        "name": ["id"],
        "role_type": ["id"],
        "movie_info": ["id", "movie_id", "info_type_id"],
        "info_type": ["id"],
        "movie_keyword": ["id", "movie_id", "keyword_id"],
        "keyword": ["id"],
        "movie_companies": ["id", "movie_id", "company_id"],
        "company_name": ["id"],
    }[table]

    null_counts = df.select([
        count(when(col(k).isNull(), 1)).alias(k)
        for k in key_columns
    ]).first().asDict()

    print("Key-column null counts:", null_counts)

    summary.append((
        table,
        len(expected_columns),
        str(OUTPUT / table),
        "SUCCESS"
    ))

summary_df = spark.createDataFrame(
    summary,
    ["table_name", "column_count", "output_path", "status"]
)

summary_df.coalesce(1).write.mode("overwrite").option(
    "header", "true"
).csv(str(PROJECT / "results/job/schema_validation"))

summary_df.show(truncate=False)

spark.stop()
