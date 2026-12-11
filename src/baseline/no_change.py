
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = (
    SparkSession.builder
    .appName("BD03-No-Change-Baseline")
    .master("spark://172.20.108.36:7077")
    .config("spark.driver.host", "172.20.108.36")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.shuffle.partitions", "10")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

base = "/home/nikhil/BD03_PROJECT/data/dataset"

cases = [
    "tpcds-sf1",
    "zipf-0.5",
    "zipf-1.0",
    "zipf-1.5",
    "zipf-2.0"
]

for case in cases:
    print(f"\n========== {case} ==========")

    spark.sparkContext.setJobGroup(
        f"no_change_{case}",
        f"no_change dataset={case}",
        interruptOnCancel=True
    )

    sales = spark.read.parquet(
        f"{base}/{case}/store_sales.parquet"
    )
    customer = spark.read.parquet(
        f"{base}/tpcds-sf1/customer.parquet"
    )

    sales.createOrReplaceTempView("store_sales")
    customer.createOrReplaceTempView("customer")

    result = spark.sql("""
        SELECT
            c.c_customer_sk AS customer_key,
            COUNT(*) AS sales_rows
        FROM store_sales s
        JOIN customer c
          ON s.ss_customer_sk = c.c_customer_sk
        GROUP BY c.c_customer_sk
    """)

    result_count = result.count()

    print("Result groups:", result_count)
    print("Top 5 customer keys:")
    result.orderBy(
        col("sales_rows").desc(),
        col("customer_key")
    ).show(5, truncate=False)

spark.stop()
