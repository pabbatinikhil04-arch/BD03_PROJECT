from pathlib import Path
import csv

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data" / "dataset"
OUT = ROOT / "results" / "controlled_benchmark" / "plan_diagnostics_zipf_1_0"

OUT.mkdir(parents=True, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("BD03_Join_Plan_Diagnostics")
    .master("local[4]")
    .config("spark.sql.shuffle.partitions", "10")
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.eventLog.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

sales = (
    spark.read.parquet(str(DATA / "zipf-1.0" / "store_sales.parquet"))
    .select(F.col("ss_customer_sk").alias("customer_key"))
    .filter(F.col("customer_key").isNotNull())
)

customers = (
    spark.read.parquet(str(DATA / "tpcds-sf1" / "customer.parquet"))
    .select(F.col("c_customer_sk").alias("customer_key"))
    .filter(F.col("customer_key").isNotNull())
)

def make_result(dimension):
    joined = sales.join(dimension, "customer_key", "inner")
    return (
        joined.groupBy("customer_key")
        .agg(F.count("*").alias("sales_rows"))
    )

def inspect(name, result):
    # Execute the actual result DataFrame. This allows AQE to finalize
    # the physical plan for this query before we inspect it.
    groups = 0
    joined_rows = 0

    for row in result.toLocalIterator():
        groups += 1
        joined_rows += int(row["sales_rows"])

    plan = result._jdf.queryExecution().executedPlan().toString()

    (OUT / f"{name}.txt").write_text(
        plan, encoding="utf-8"
    )

    print(f"\\n========== {name} ==========")
    print("Result groups:", groups)
    print("Joined rows:", joined_rows)
    print("BroadcastHashJoin:", "BroadcastHashJoin" in plan)
    print("SortMergeJoin:", "SortMergeJoin" in plan)
    print("AdaptiveSparkPlan:", "AdaptiveSparkPlan" in plan)
    print("Final AQE plan:", "isFinalPlan=true" in plan)
    print("AQE shuffle read:", "AQEShuffleRead" in plan)
    print("Skew marker:", "isskew=true" in plan.lower())

    return plan, groups, joined_rows

rows = []

try:
    # Ordinary shuffle baseline.
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    baseline = make_result(customers)

    p, groups, joined_rows = inspect("no_change", baseline)
    rows.append([
        "no_change",
        groups,
        joined_rows,
        "BroadcastHashJoin" in p,
        "SortMergeJoin" in p,
        "AQEShuffleRead" in p,
    ])

    # Explicit broadcast() hint.
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    broadcast_result = make_result(F.broadcast(customers))

    p, groups, joined_rows = inspect("broadcast_function_hint", broadcast_result)
    rows.append([
        "broadcast_function_hint",
        groups,
        joined_rows,
        "BroadcastHashJoin" in p,
        "SortMergeJoin" in p,
        "AQEShuffleRead" in p,
    ])

    # DataFrame hint.
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    hinted_customers = customers.hint("broadcast")
    hinted_result = make_result(hinted_customers)

    p, groups, joined_rows = inspect("broadcast_dataframe_hint", hinted_result)
    rows.append([
        "broadcast_dataframe_hint",
        groups,
        joined_rows,
        "BroadcastHashJoin" in p,
        "SortMergeJoin" in p,
        "AQEShuffleRead" in p,
    ])

    # AQE default configuration. This is an actual execution,
    # followed by inspection of the adaptive plan.
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

    aqe_result = make_result(customers)
    p, groups, joined_rows = inspect("aqe_default", aqe_result)

    rows.append([
        "aqe_default",
        groups,
        joined_rows,
        "BroadcastHashJoin" in p,
        "SortMergeJoin" in p,
        "AQEShuffleRead" in p,
    ])

    with (OUT / "plan_diagnostic_summary.csv").open(
        "w", newline=""
    ) as f:
        writer = csv.writer(f)
        writer.writerow([
            "test", "result_groups", "joined_rows",
            "broadcast_hash_join", "sort_merge_join",
            "aqe_shuffle_read",
        ])
        writer.writerows(rows)

    print("\n========== DIAGNOSTIC COMPLETED ==========")
    print("Output directory:", OUT)
    print("Summary:", OUT / "plan_diagnostic_summary.csv")

finally:
    spark.stop()
