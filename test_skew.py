
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = (
    SparkSession.builder
    .appName("BD03-Zipf-Dataset-Validation")
    .master("spark://172.20.108.36:7077")
    .config("spark.driver.host", "172.20.108.36")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.executor.memory", "1g")
    .getOrCreate()
)

base = "/home/nikhil/BD03_PROJECT/data/dataset"

cases = [
    "zipf-0.5",
    "zipf-1.0",
    "zipf-1.5",
    "zipf-2.0"
]

for case in cases:
    print("\n==========", case, "==========")

    sales = spark.read.parquet(
        f"{base}/{case}/store_sales.parquet"
    )

    total = sales.count()

    top_keys = (
        sales.groupBy("ss_customer_sk")
        .agg(count("*").alias("sales_rows"))
        .filter(col("ss_customer_sk").isNotNull())
        .orderBy(col("sales_rows").desc(),
                 col("ss_customer_sk").asc())
        .limit(5)
    )

    print("TOTAL SALES ROWS:", total)
    top_keys.show(truncate=False)

spark.stop()
