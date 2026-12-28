import csv
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2]
DATASETS = [
    "zipf-0.5",
    "zipf-1.0",
    "zipf-1.5",
    "zipf-2.0",
    "tpcds-sf1",
]

KEY_COLUMN = "ss_customer_sk"
PARTITIONS = 10

OUTPUT = ROOT / "results" / "bpag_r" / "indivisible_key_lower_bound.csv"


def read_previous_metrics(dataset):
    path = (
        ROOT / "results" / "bpag_r"
        / f"hash_vs_bpag_r_{dataset}_summary.csv"
    )

    if not path.exists():
        return None, None

    with path.open("r", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    metrics = {
        row["strategy"]: float(row["median_max_to_average"])
        for row in rows
    }

    return (
        metrics.get("HASH"),
        metrics.get("BPAG_R_ORACLE"),
    )


def main():
    spark = (
        SparkSession.builder
        .appName("BD03_BPAG_R_Indivisible_Key_Lower_Bound")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    results = []

    try:
        for dataset in DATASETS:
            parquet_path = (
                ROOT / "data" / "dataset"
                / dataset / "store_sales.parquet"
            )

            if not parquet_path.exists():
                print(f"SKIP: {dataset} - Parquet file missing")
                continue

            print(f"\nAnalyzing: {dataset}")

            df = (
                spark.read.parquet(str(parquet_path))
                .select(F.col(KEY_COLUMN).alias("key"))
                .filter(F.col("key").isNotNull())
            )

            total_rows = df.count()

            frequencies = (
                df.groupBy("key")
                .agg(F.count(F.lit(1)).alias("frequency"))
            )

            stats = (
                frequencies.agg(
                    F.count(F.lit(1)).alias("distinct_keys"),
                    F.max("frequency").alias("max_key_frequency"),
                )
                .first()
            )

            distinct_keys = int(stats["distinct_keys"])
            max_key_frequency = int(stats["max_key_frequency"])

            average_rows = total_rows / PARTITIONS

            lower_bound = max(
                1.0,
                max_key_frequency / average_rows
            )

            hash_ratio, bpag_ratio = read_previous_metrics(dataset)

            gap = (
                bpag_ratio - lower_bound
                if bpag_ratio is not None else None
            )

            relative_gap_pct = (
                ((bpag_ratio / lower_bound) - 1.0) * 100.0
                if bpag_ratio is not None else None
            )

            near_bound = (
                abs(relative_gap_pct) <= 1.0
                if relative_gap_pct is not None else None
            )

            row = {
                "dataset": dataset,
                "total_rows": total_rows,
                "distinct_keys": distinct_keys,
                "partitions": PARTITIONS,
                "max_key_frequency": max_key_frequency,
                "average_rows_per_partition": round(average_rows, 4),
                "theoretical_lower_bound_max_avg": round(lower_bound, 6),
                "hash_observed_max_avg": hash_ratio,
                "bpag_r_oracle_observed_max_avg": bpag_ratio,
                "bpag_r_gap_above_lower_bound": (
                    round(gap, 6) if gap is not None else None
                ),
                "bpag_r_relative_gap_percent": (
                    round(relative_gap_pct, 4)
                    if relative_gap_pct is not None else None
                ),
                "within_1_percent_of_lower_bound": near_bound,
            }

            results.append(row)

            print("Rows:", total_rows)
            print("Distinct keys:", distinct_keys)
            print("Largest key frequency:", max_key_frequency)
            print("Theoretical lower bound:", round(lower_bound, 6))
            print("BPAG-R observed:", bpag_ratio)
            print("Gap above lower bound:", gap)

        if not results:
            raise RuntimeError("No datasets were successfully analyzed.")

        OUTPUT.parent.mkdir(parents=True, exist_ok=True)

        with OUTPUT.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(
                f,
                fieldnames=list(results[0].keys())
            )
            writer.writeheader()
            writer.writerows(results)

        print("\n========== LOWER-BOUND ANALYSIS ==========")
        print("Datasets analyzed:", len(results))
        print("Saved:", OUTPUT)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
