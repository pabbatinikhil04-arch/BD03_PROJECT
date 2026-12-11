
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = (
    SparkSession.builder
    .appName("BD03-Exact-Heavy-Key-Detection")
    .master("spark://172.20.108.36:7077")
    .config("spark.driver.host", "172.20.108.36")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.executor.memory", "1g")
    .getOrCreate()
)

base = "/home/nikhil/BD03_PROJECT/data/dataset"
output = "/home/nikhil/BD03_PROJECT/results/exact_key_counts"

cases = [
    "tpcds-sf1",
    "zipf-0.5",
    "zipf-1.0",
    "zipf-1.5",
    "zipf-2.0"
]

for case in cases:
    print(f"\nProcessing: {case}")

    sales = spark.read.parquet(
        f"{base}/{case}/store_sales.parquet"
    )

    total_rows = sales.count()

    null_rows = sales.filter(
        col("ss_customer_sk").isNull()
    ).count()

    frequencies = (
        sales.filter(col("ss_customer_sk").isNotNull())
        .groupBy("ss_customer_sk")
        .agg(count("*").alias("key_count"))
    )

    distinct_keys = frequencies.count()

    maximum = frequencies.agg(
        {"key_count": "max"}
    ).first()[0]

    print("Total rows:", total_rows)
    print("Null key rows:", null_rows)
    print("Distinct non-null keys:", distinct_keys)
    print("Maximum key frequency:", maximum)

    frequencies.orderBy(
        col("ss_customer_sk")
    ).coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(f"{output}/{case}")

spark.stop()

