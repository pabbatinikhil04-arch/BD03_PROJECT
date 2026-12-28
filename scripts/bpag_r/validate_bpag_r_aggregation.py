import csv
from pathlib import Path

from pyspark.sql import SparkSession
from src.bpag_r.bpag_r_core import build_partition_plan

P = 10
DATA = "data/dataset/zipf-1.0/store_sales.parquet"
COUNTS = "results/exact_key_counts/zipf-1.0"
OUTPUT = Path("results/bpag_r/bpag_r_aggregation_validation.csv")

spark = (
    SparkSession.builder
    .appName("BD03_BPAG_R_Aggregation_Correctness")
    .master("local[*]")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

try:
    sales = spark.read.parquet(DATA).select("ss_customer_sk")

    frequency_df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(COUNTS)
        .select("ss_customer_sk", "key_count")
    )

    exact_counts = {
        int(r["ss_customer_sk"]): int(r["key_count"])
        for r in frequency_df.collect()
        if r["ss_customer_sk"] is not None
    }

    plan = build_partition_plan(
        exact_counts,
        partition_count=P,
        high_weight_fraction=0.20,
        tolerance=0.92,
        seed=42
    )

    mapping = {
        int(k): int(v)
        for k, v in plan["all_assignments"].items()
    }

    rows = (
        sales.where("ss_customer_sk IS NOT NULL")
        .rdd.map(lambda r: (int(r[0]), 1))
    )

    # Ordinary Spark aggregation.
    baseline = dict(rows.reduceByKey(lambda a, b: a + b).collect())

    # BPAG-R: deterministic driver-side key-to-partition mapping.
    routed = rows.partitionBy(P, lambda key: mapping[int(key)])
    bpag_result = dict(
        routed.reduceByKey(lambda a, b: a + b).collect()
    )

    missing = set(baseline) - set(bpag_result)
    extra = set(bpag_result) - set(baseline)
    mismatches = [
        key for key in baseline.keys() & bpag_result.keys()
        if baseline[key] != bpag_result[key]
    ]

    passed = (
        not missing
        and not extra
        and not mismatches
        and baseline == exact_counts
    )

    print("\n========== BPAG-R AGGREGATION VALIDATION ==========")
    print("Baseline distinct keys:", len(baseline))
    print("BPAG-R distinct keys:", len(bpag_result))
    print("Missing keys:", len(missing))
    print("Extra keys:", len(extra))
    print("Value mismatches:", len(mismatches))
    print("Baseline matches exact-count CSV:", baseline == exact_counts)
    print("RESULT:", "PASS" if passed else "FAIL")

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "dataset", "method", "partition_count",
            "baseline_keys", "bpag_keys",
            "missing_keys", "extra_keys",
            "value_mismatches", "matches_exact_counts", "status"
        ])
        writer.writerow([
            "zipf-1.0", "BPAG_R", P,
            len(baseline), len(bpag_result),
            len(missing), len(extra), len(mismatches),
            baseline == exact_counts,
            "PASS" if passed else "FAIL"
        ])

    print("Saved:", OUTPUT)

    if not passed:
        raise RuntimeError("BPAG-R aggregation correctness validation failed.")

finally:
    spark.stop()
