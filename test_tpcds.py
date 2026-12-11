
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("BD03-TPCDS-Smoke-Test")
    .master("spark://172.20.108.36:7077")
    .config("spark.driver.host", "172.20.108.36")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.executor.memory", "1g")
    .getOrCreate()
)

dataset = "file:///home/nikhil/BD03_PROJECT/data/dataset"

sales = spark.read.parquet(
    f"{dataset}/tpcds-sf1/store_sales.parquet"
)

customers = spark.read.parquet(
    f"{dataset}/tpcds-sf1/customer.parquet"
)

print("STORE SALES ROW COUNT:", sales.count())
print("CUSTOMER ROW COUNT:", customers.count())

sales.createOrReplaceTempView("store_sales")
customers.createOrReplaceTempView("customer")

result = spark.sql("""
    SELECT
        c.c_customer_sk AS customer_key,
        COUNT(*) AS sales_rows
    FROM store_sales s
    JOIN customer c
      ON s.ss_customer_sk = c.c_customer_sk
    GROUP BY c.c_customer_sk
    ORDER BY sales_rows DESC, customer_key
    LIMIT 5
""")

result.show(truncate=False)

spark.stop()
