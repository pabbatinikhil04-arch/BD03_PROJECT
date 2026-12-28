from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, ceil, least, greatest, lit, monotonically_increasing_id
)
from pathlib import Path
import csv
import math

P = 10
DATA = "data/dataset/zipf-1.0/store_sales.parquet"
COUNTS = "results/exact_key_counts/zipf-1.0"
OUT = Path("results/bpag_r")
OUT.mkdir(parents=True, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("BD03_Zipf1_Hash_vs_BPAG_R")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", str(P))
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

try:
    print("Loading ZIPF-1.0 sales data...")
    sales = spark.read.parquet(DATA)

    frequency = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(COUNTS)
        .select(
            col("ss_customer_sk").cast("long"),
            col("key_count").cast("long")
        )
    )

    # Use the same non-null, frequency-indexed rows for both methods.
    indexed = (
        sales.join(frequency, "ss_customer_sk", "inner")
        .select("ss_customer_sk", "key_count")
        .withColumn("_row_id", monotonically_increasing_id())
        .cache()
    )

    total_rows = indexed.count()
    if total_rows == 0:
        raise RuntimeError("No matching sales rows found. Check DATA and COUNTS paths.")

    target_rows = max(1, math.ceil(total_rows / (P * 2)))

    print("Input records:", total_rows)
    print("Target rows per partition:", target_rows)

    # Baseline: all records for a customer key go to one hash partition.
    hash_pairs = indexed.select("ss_customer_sk").rdd.map(
        lambda r: (int(r[0]), 1)
    )
    hash_rdd = hash_pairs.partitionBy(P)

    # BPAG-style split: heavy keys receive multiple subpartitions.
    split_rows = (
        indexed
        .withColumn(
            "split_count",
            greatest(
                lit(1),
                least(
                    lit(P),
                    ceil(col("key_count") / lit(target_rows)).cast("int")
                )
            )
        )
        .withColumn(
            "salt",
            col("_row_id") % col("split_count")
        )
    )

    split_pairs = split_rows.select(
        "ss_customer_sk", "salt"
    ).rdd.map(
        lambda r: ((int(r[0]), int(r[1])), 1)
    )
    bpag_rdd = split_pairs.partitionBy(P)

    def get_loads(rdd):
        result = rdd.mapPartitionsWithIndex(
            lambda pid, it: [(pid, sum(v for _, v in it))]
        ).collect()
        return [dict(result).get(i, 0) for i in range(P)]

    def calculate_metrics(loads):
        average = sum(loads) / P
        return {
            "loads": loads,
            "minimum": min(loads),
            "maximum": max(loads),
            "average": average,
            "max_average_ratio": max(loads) / average if average else 0,
            "empty_partitions": sum(x == 0 for x in loads)
        }

    hash_loads = get_loads(hash_rdd)
    bpag_loads = get_loads(bpag_rdd)

    hash_result = calculate_metrics(hash_loads)
    bpag_result = calculate_metrics(bpag_loads)

    assert sum(hash_loads) == total_rows
    assert sum(bpag_loads) == total_rows

    print("\n========== SPARK HASH PARTITIONER ==========")
    print(hash_result)

    print("\n========== BPAG-STYLE SPLIT ==========")
    print(bpag_result)

    output = OUT / "zipf1_hash_vs_bpag_split.csv"
    with output.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "dataset", "method", "partition", "records",
            "minimum", "maximum", "average",
            "max_average_ratio", "empty_partitions", "total_records"
        ])

        for method, result in [
            ("Spark_HashPartitioner", hash_result),
            ("BPAG_style_split", bpag_result)
        ]:
            for pid, records in enumerate(result["loads"]):
                writer.writerow([
                    "zipf-1.0", method, pid, records,
                    result["minimum"], result["maximum"],
                    result["average"], result["max_average_ratio"],
                    result["empty_partitions"], total_rows
                ])

    print("\nRecord-count validation: PASS")
    print("Saved:", output)

    indexed.unpersist()

finally:
    spark.stop()
