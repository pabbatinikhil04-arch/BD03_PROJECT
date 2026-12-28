import csv
import math
import os
import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel


ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = ROOT / "data" / "dataset"

PARTITIONS = int(os.environ.get("BD03_PARTITIONS", "10"))
SALT_BUCKETS = int(os.environ.get("BD03_SALT_BUCKETS", "8"))
MEASURED_RUNS = int(os.environ.get("BD03_RUNS", "5"))

DEFAULT_DATASETS = [
    "tpcds-sf1",
    "zipf-0.5",
    "zipf-1.0",
    "zipf-1.5",
    "zipf-2.0",
]

DATASETS = [
    x.strip()
    for x in os.environ.get(
        "BD03_DATASETS", ",".join(DEFAULT_DATASETS)
    ).split(",")
    if x.strip()
]

OUTPUT_DIR = Path(
    os.environ.get(
        "BD03_OUTPUT_DIR",
        str(ROOT / "results" / "controlled_benchmark" / "local_v1"),
    )
)

EVENT_DIR = Path(
    os.environ.get(
        "BD03_EVENT_DIR",
        str(ROOT / "logs" / "spark-events-local"),
    )
)

STRATEGIES = [
    "NO_CHANGE_SHUFFLE",
    "AQE_SKEW_JOIN",
    "BROADCAST_JOIN",
    "SALTED_AGG_8",
    "EXACT_FREQ_SPLIT_AGG",
]


def build_result(strategy, sales, customers, target_rows):
    if strategy == "BROADCAST_JOIN":
        joined = sales.join(
            F.broadcast(customers),
            on="customer_key",
            how="inner",
        )

        return (
            joined.groupBy("customer_key")
            .agg(F.count(F.lit(1)).alias("sales_rows"))
        )

    if strategy == "SALTED_AGG_8":
        joined = sales.join(
            customers,
            on="customer_key",
            how="inner",
        )

        salted = joined.withColumn(
            "_salt",
            F.pmod(
                F.monotonically_increasing_id(),
                F.lit(SALT_BUCKETS),
            ),
        )

        partial = (
            salted.groupBy("customer_key", "_salt")
            .agg(F.count(F.lit(1)).alias("_partial_count"))
        )

        return (
            partial.groupBy("customer_key")
            .agg(
                F.sum("_partial_count").alias("sales_rows")
            )
        )

    if strategy == "EXACT_FREQ_SPLIT_AGG":
        frequencies = (
            sales.groupBy("customer_key")
            .agg(F.count(F.lit(1)).alias("_frequency"))
        )

        split_count = F.greatest(
            F.lit(1),
            F.least(
                F.lit(PARTITIONS),
                F.ceil(
                    F.col("_frequency") / F.lit(target_rows)
                ).cast("int"),
            ),
        )

        tagged = (
            sales.join(frequencies, "customer_key", "inner")
            .join(customers, "customer_key", "inner")
            .withColumn("_split_count", split_count)
            .withColumn(
                "_salt",
                F.pmod(
                    F.monotonically_increasing_id(),
                    F.col("_split_count"),
                ),
            )
        )

        partial = (
            tagged.groupBy("customer_key", "_salt")
            .agg(F.count(F.lit(1)).alias("_partial_count"))
        )

        return (
            partial.groupBy("customer_key")
            .agg(
                F.sum("_partial_count").alias("sales_rows")
            )
        )

    # NO_CHANGE_SHUFFLE and AQE_SKEW_JOIN use the same query.
    joined = sales.join(
        customers,
        on="customer_key",
        how="inner",
    )

    return (
        joined.groupBy("customer_key")
        .agg(F.count(F.lit(1)).alias("sales_rows"))
    )


def result_statistics(result):
    # Materialize the actual grouped result DataFrame.
    # The compact grouped output is collected consistently for every strategy.
    rows = result.collect()

    groups = len(rows)
    joined_rows = sum(int(row["sales_rows"]) for row in rows)
    max_group = max(
        (int(row["sales_rows"]) for row in rows),
        default=0,
    )

    return groups, joined_rows, max_group


def validate_result(candidate, reference):
    a = candidate.alias("a")
    b = reference.alias("b")

    mismatch_count = (
        a.join(b, on="customer_key", how="full_outer")
        .filter(
            F.col("a.sales_rows").isNull()
            | F.col("b.sales_rows").isNull()
            | (
                F.col("a.sales_rows")
                != F.col("b.sales_rows")
            )
        )
        .count()
    )

    return int(mismatch_count)


def main():
    if PARTITIONS < 1 or SALT_BUCKETS < 2 or MEASURED_RUNS < 1:
        raise ValueError(
            "Partitions, salt buckets, and measured runs are invalid."
        )

    for dataset in DATASETS:
        data_path = DATA_ROOT / dataset / "store_sales.parquet"
        if not data_path.exists():
            raise FileNotFoundError(data_path)

    customer_path = DATA_ROOT / "tpcds-sf1" / "customer.parquet"
    if not customer_path.exists():
        raise FileNotFoundError(customer_path)

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    EVENT_DIR.mkdir(parents=True, exist_ok=True)

    plans_dir = OUTPUT_DIR / "physical_plans"
    plans_dir.mkdir(parents=True, exist_ok=True)

    event_uri = EVENT_DIR.resolve().as_uri()

    spark = (
        SparkSession.builder
        .appName("BD03_Local_Controlled_Strategy_Benchmark")
        .master(os.environ.get("JOB_SPARK_MASTER", "local[4]"))
        .config("spark.sql.shuffle.partitions", str(PARTITIONS))
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", event_uri)
        .config("spark.eventLog.compress", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    raw_path = OUTPUT_DIR / "controlled_benchmark_runs.csv"
    summary_path = OUTPUT_DIR / "controlled_benchmark_summary.csv"

    run_columns = [
        "dataset",
        "strategy",
        "run_type",
        "run_number",
        "job_group_id",
        "input_non_null_sales_rows",
        "result_groups",
        "joined_rows",
        "max_group_rows",
        "elapsed_seconds",
        "correctness_mismatches",
    ]

    summary_columns = [
        "dataset",
        "strategy",
        "measured_runs",
        "median_seconds",
        "q1_seconds",
        "q3_seconds",
        "min_seconds",
        "max_seconds",
        "result_groups",
        "joined_rows",
        "max_group_rows",
        "correctness_mismatches",
    ]

    summary_rows = []

    print("========== CONTROLLED LOCAL BENCHMARK ==========")
    print("Spark version:", spark.version)
    print("Datasets:", DATASETS)
    print("Partitions:", PARTITIONS)
    print("Salt buckets:", SALT_BUCKETS)
    print("Measured runs:", MEASURED_RUNS)
    print("Broadcast threshold: disabled except explicit broadcast strategy")
    print("Output:", OUTPUT_DIR)
    print("Event logs:", EVENT_DIR)

    try:
        with raw_path.open("w", newline="") as raw_file:
            writer = csv.DictWriter(raw_file, fieldnames=run_columns)
            writer.writeheader()

            for dataset in DATASETS:
                print(f"\n========== DATASET: {dataset} ==========")

                sales_path = DATA_ROOT / dataset / "store_sales.parquet"

                sales = (
                    spark.read.parquet(str(sales_path))
                    .select(
                        F.col("ss_customer_sk").alias("customer_key")
                    )
                    .filter(F.col("customer_key").isNotNull())
                )

                customers = (
                    spark.read.parquet(str(customer_path))
                    .select(
                        F.col("c_customer_sk").alias("customer_key")
                    )
                    .filter(F.col("customer_key").isNotNull())
                )

                # Customer dimension must be unique on the join key.
                duplicate_keys = (
                    customers.groupBy("customer_key")
                    .count()
                    .filter(F.col("count") > 1)
                    .limit(1)
                    .count()
                )

                if duplicate_keys:
                    raise RuntimeError(
                        "Customer dimension has duplicate customer keys. "
                        "Stop: do not benchmark until join semantics are checked."
                    )

                input_rows = sales.count()
                target_rows = max(
                    1, math.ceil(input_rows / PARTITIONS)
                )

                print("Non-null sales rows:", input_rows)
                print("Target rows per partition:", target_rows)

                # Correctness reference: ordinary shuffle join + aggregation.
                spark.conf.set("spark.sql.adaptive.enabled", "false")
                spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
                spark.conf.set(
                    "spark.sql.adaptive.autoBroadcastJoinThreshold", "-1"
                )

                spark.sparkContext.setJobGroup(
                    f"bd03.{dataset}.reference",
                    f"Reference aggregation for {dataset}",
                    interruptOnCancel=True,
                )

                reference = build_result(
                    "NO_CHANGE_SHUFFLE",
                    sales,
                    customers,
                    target_rows,
                ).persist(StorageLevel.MEMORY_AND_DISK)

                ref_groups, ref_joined_rows, ref_max_group = (
                    result_statistics(reference)
                )

                print(
                    "Reference groups:", ref_groups,
                    "| joined rows:", ref_joined_rows,
                    "| max group:", ref_max_group,
                )

                for strategy in STRATEGIES:
                    print(f"\n--- STRATEGY: {strategy} ---")

                    is_aqe = strategy == "AQE_SKEW_JOIN"
                    spark.conf.set(
                        "spark.sql.adaptive.enabled",
                        "true" if is_aqe else "false",
                    )
                    spark.conf.set(
                        "spark.sql.adaptive.skewJoin.enabled", "true"
                    )

                    # The broadcast experiment uses an explicit hint.
                    # Other strategies use a controlled shuffle join.
                    spark.conf.set(
                        "spark.sql.autoBroadcastJoinThreshold", "-1"
                    )
                    spark.conf.set(
                        "spark.sql.adaptive.autoBroadcastJoinThreshold",
                        "-1",
                    )

                    def execute(run_type, run_number):
                        group_id = (
                            f"bd03.{dataset}.{strategy}."
                            f"{run_type.lower()}.{run_number}"
                        )

                        spark.sparkContext.setJobGroup(
                            group_id,
                            f"{strategy}, {dataset}, {run_type}, run {run_number}",
                            interruptOnCancel=True,
                        )

                        start = time.perf_counter()

                        result = build_result(
                            strategy,
                            sales,
                            customers,
                            target_rows,
                        )

                        groups, joined_rows, max_group = (
                            result_statistics(result)
                        )

                        elapsed = time.perf_counter() - start

                        writer.writerow({
                            "dataset": dataset,
                            "strategy": strategy,
                            "run_type": run_type,
                            "run_number": run_number,
                            "job_group_id": group_id,
                            "input_non_null_sales_rows": input_rows,
                            "result_groups": groups,
                            "joined_rows": joined_rows,
                            "max_group_rows": max_group,
                            "elapsed_seconds": round(elapsed, 6),
                            "correctness_mismatches": "",
                        })
                        raw_file.flush()

                        print(
                            f"{run_type} {run_number}: "
                            f"{elapsed:.4f}s; groups={groups}; "
                            f"joined_rows={joined_rows}; "
                            f"max_group={max_group}"
                        )

                        return result, (
                            groups, joined_rows, max_group, elapsed
                        )

                    # Exactly one warm-up per strategy and dataset.
                    last_result, _ = execute("WARMUP", 0)

                    measured_times = []
                    last_stats = None

                    for run_number in range(1, MEASURED_RUNS + 1):
                        last_result, stats = execute(
                            "MEASURED", run_number
                        )
                        groups, joined_rows, max_group, elapsed = stats
                        measured_times.append(elapsed)
                        last_stats = (groups, joined_rows, max_group)

                    # Validate the final measured result against the
                    # no-change reference, outside the timed interval.
                    spark.sparkContext.setJobGroup(
                        f"bd03.{dataset}.{strategy}.validation",
                        f"Correctness validation for {strategy} on {dataset}",
                        interruptOnCancel=True,
                    )

                    mismatches = validate_result(
                        last_result, reference
                    )

                    print("Correctness mismatches:", mismatches)

                    if mismatches != 0:
                        raise RuntimeError(
                            f"Correctness FAILED: {dataset} / {strategy}"
                        )

                    query_execution = last_result._jdf.queryExecution()
                    plan_text = query_execution.executedPlan().toString()

                    # Save the plan BEFORE assertions so failed plans
                    # are retained for diagnosis.
                    plan_file = (
                        plans_dir / f"{dataset}_{strategy}.txt"
                    )
                    plan_file.write_text(plan_text, encoding="utf-8")

                    debug_file = (
                        plans_dir /
                        f"{dataset}_{strategy}_query_execution.txt"
                    )
                    debug_file.write_text(
                        query_execution.toString(),
                        encoding="utf-8",
                    )

                    if strategy == "BROADCAST_JOIN":
                        print(
                            "Broadcast threshold:",
                            spark.conf.get(
                                "spark.sql.autoBroadcastJoinThreshold"
                            ),
                        )
                        print(
                            "AQE enabled:",
                            spark.conf.get("spark.sql.adaptive.enabled"),
                        )
                        print("Broadcast physical plan:")
                        print(plan_text)

                    if strategy == "BROADCAST_JOIN":
                        if "BroadcastHashJoin" not in plan_text:
                            raise RuntimeError(
                                "PLAN VALIDATION FAILED: BROADCAST_JOIN "
                                "did not produce BroadcastHashJoin."
                            )

                    if strategy == "NO_CHANGE_SHUFFLE":
                        if "SortMergeJoin" not in plan_text:
                            raise RuntimeError(
                                "PLAN VALIDATION FAILED: NO_CHANGE_SHUFFLE "
                                "did not produce SortMergeJoin."
                            )

                    if strategy == "AQE_SKEW_JOIN":
                        if "AdaptiveSparkPlan" not in plan_text:
                            raise RuntimeError(
                                "PLAN VALIDATION FAILED: AQE plan missing."
                            )
                        if "isFinalPlan=true" not in plan_text:
                            raise RuntimeError(
                                "PLAN VALIDATION FAILED: AQE plan is not final."
                            )

                    plan_file = (
                        plans_dir / f"{dataset}_{strategy}.txt"
                    )
                    plan_file.write_text(
                        plan_text, encoding="utf-8"
                    )

                    q1, _, q3 = statistics.quantiles(
                        measured_times,
                        n=4,
                        method="inclusive",
                    )

                    groups, joined_rows, max_group = last_stats

                    summary_rows.append({
                        "dataset": dataset,
                        "strategy": strategy,
                        "measured_runs": MEASURED_RUNS,
                        "median_seconds": round(
                            statistics.median(measured_times), 6
                        ),
                        "q1_seconds": round(q1, 6),
                        "q3_seconds": round(q3, 6),
                        "min_seconds": round(min(measured_times), 6),
                        "max_seconds": round(max(measured_times), 6),
                        "result_groups": groups,
                        "joined_rows": joined_rows,
                        "max_group_rows": max_group,
                        "correctness_mismatches": mismatches,
                    })

                    print(
                        "MEDIAN:", round(
                            statistics.median(measured_times), 4
                        ), "seconds"
                    )

                reference.unpersist()

        with summary_path.open("w", newline="") as summary_file:
            writer = csv.DictWriter(
                summary_file, fieldnames=summary_columns
            )
            writer.writeheader()
            writer.writerows(summary_rows)

        print("\n========== BENCHMARK COMPLETED ==========")
        print("Run rows:", sum(
            1 + MEASURED_RUNS
            for _ in DATASETS
            for _ in STRATEGIES
        ))
        print("Summary rows:", len(summary_rows))
        print("All strategy correctness checks: PASS")
        print("Runs:", raw_path)
        print("Summary:", summary_path)
        print("Physical plans:", plans_dir)
        print("Event log directory:", EVENT_DIR)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
