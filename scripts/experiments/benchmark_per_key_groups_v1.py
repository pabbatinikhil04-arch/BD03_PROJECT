import csv
import math
import os
import time
import statistics
from pathlib import Path
from collections import Counter, defaultdict

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel


# ============================================================
# CONFIGURATION
# ============================================================

ROOT = Path(__file__).resolve().parents[2]

DATA_ROOT = ROOT / "data" / "dataset"

ORACLE_FILE = (
    ROOT / "results" / "cost_model_v1"
    / "oracle_heavy_key_groups_gt1pct.csv"
)

PARTITIONS = 10
SALT_BUCKETS = 8
MEASURED_RUNS = 5

OUT = ROOT / "results" / "per_key_group_benchmark_v1"

EVENT_DIR = ROOT / "logs" / "spark-events-local" / "per_key_group_v1"

STRATEGIES = [
    "NO_CHANGE_SHUFFLE",
    "BROADCAST_JOIN",
    "SALTED_AGG_8",
    "EXACT_FREQ_SPLIT_AGG",
]

RUN_COLUMNS = [
    "dataset",
    "key",
    "exact_frequency",
    "frequency_share",
    "strategy",
    "run_type",
    "run_number",
    "job_group_id",
    "elapsed_seconds",
    "result_groups",
    "joined_rows",
    "max_group_rows",
    "correctness_mismatches",
    "validation_status",
    "input_rows",
    "target_rows",
    "partitions",
    "salt_buckets",
    "timing_scope",
    "plan_file",
]

VALIDATION_COLUMNS = [
    "dataset",
    "key",
    "strategy",
    "reference_groups",
    "candidate_groups",
    "correctness_mismatches",
    "validation_status",
]

SUMMARY_COLUMNS = [
    "dataset",
    "key",
    "exact_frequency",
    "frequency_share",
    "strategy",
    "measured_runs",
    "median_seconds",
    "q1_seconds",
    "q3_seconds",
    "min_seconds",
    "max_seconds",
    "all_runs_correct",
]

WINNER_COLUMNS = [
    "dataset",
    "key",
    "exact_frequency",
    "frequency_share",
    "exhaustive_best_strategy",
    "best_median_seconds",
    "second_best_strategy",
    "second_best_median_seconds",
    "improvement_vs_second_best_percent",
    "correctness_status",
]


# ============================================================
# EXACT STRATEGY IMPLEMENTATIONS FROM V3 BENCHMARK
# ============================================================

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
            .agg(F.sum("_partial_count").alias("sales_rows"))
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
            .agg(F.sum("_partial_count").alias("sales_rows"))
        )

    # NO_CHANGE_SHUFFLE
    joined = sales.join(
        customers,
        on="customer_key",
        how="inner",
    )

    return (
        joined.groupBy("customer_key")
        .agg(F.count(F.lit(1)).alias("sales_rows"))
    )


# ============================================================
# HELPERS
# ============================================================

def read_csv(path):
    if not path.exists():
        raise FileNotFoundError(path)

    with path.open(
        "r", newline="", encoding="utf-8-sig"
    ) as f:
        reader = csv.DictReader(f)

        if not reader.fieldnames:
            raise ValueError(f"Missing header: {path}")

        return list(reader)


def write_row(writer, file_handle, row):
    writer.writerow(row)
    file_handle.flush()


def result_statistics(rows):
    groups = len(rows)

    joined_rows = sum(
        int(r["sales_rows"]) for r in rows
    )

    max_group = max(
        (int(r["sales_rows"]) for r in rows),
        default=0,
    )

    return groups, joined_rows, max_group


def normalize_result(rows):
    return Counter(
        (
            str(row["customer_key"]),
            int(row["sales_rows"]),
        )
        for row in rows
    )


def mismatch_count(expected, actual):
    missing = expected - actual
    extra = actual - expected

    return sum(missing.values()) + sum(extra.values())


def quantile(values, probability):
    return float(
        statistics.quantiles(
            values,
            n=4,
            method="inclusive",
        )[0 if probability == 0.25 else 2]
    )


def set_group(spark, group_id, description):
    spark.sparkContext.setJobGroup(
        group_id,
        description,
        interruptOnCancel=True,
    )


# ============================================================
# MAIN
# ============================================================

def main():

    if not ORACLE_FILE.exists():
        raise FileNotFoundError(
            f"Oracle list missing: {ORACLE_FILE}"
        )

    if OUT.exists() and any(OUT.iterdir()):
        raise RuntimeError(
            f"Output folder is not empty: {OUT}\n"
            "Preserve previous results and use a new versioned folder."
        )

    OUT.mkdir(parents=True, exist_ok=True)
    EVENT_DIR.mkdir(parents=True, exist_ok=True)

    oracle_rows = read_csv(ORACLE_FILE)

    required = {
        "dataset",
        "key",
        "exact_frequency",
        "input_rows",
        "frequency_share",
    }

    if not oracle_rows:
        raise RuntimeError("Oracle heavy-key file is empty.")

    missing = required - set(oracle_rows[0].keys())

    if missing:
        raise ValueError(
            f"Missing Oracle columns: {sorted(missing)}"
        )

    # Validate unique dataset/key pairs.
    seen = set()

    for row in oracle_rows:
        pair = (row["dataset"], row["key"])

        if pair in seen:
            raise ValueError(f"Duplicate Oracle key: {pair}")

        seen.add(pair)

    by_dataset = defaultdict(list)

    for row in oracle_rows:
        by_dataset[row["dataset"]].append(row)

    event_uri = EVENT_DIR.resolve().as_uri()

    spark = (
        SparkSession.builder
        .appName("BD03_Per_Key_Group_Benchmark_V1")
        .master(os.environ.get("JOB_SPARK_MASTER", "local[4]"))
        .config("spark.sql.shuffle.partitions", str(PARTITIONS))
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config(
            "spark.sql.adaptive.autoBroadcastJoinThreshold",
            "-1",
        )
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", event_uri)
        .config("spark.eventLog.compress", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("\n========== PER-KEY-GROUP BENCHMARK V1 ==========")
    print("Spark:", spark.version)
    print("Oracle groups:", len(oracle_rows))
    print("Datasets:", len(by_dataset))
    print("Strategies:", STRATEGIES)
    print("Warm-up: 1")
    print("Measured runs:", MEASURED_RUNS)
    print("Partitions:", PARTITIONS)
    print("Salt buckets:", SALT_BUCKETS)
    print("Output:", OUT)

    raw_path = OUT / "per_key_group_runs.csv"
    validation_path = OUT / "per_key_group_validation.csv"
    plan_audit_path = OUT / "physical_plan_audit.csv"

    summary_rows = []
    validation_rows = []
    plan_rows = []
    failed = False

    try:

        with (
            raw_path.open("w", newline="", encoding="utf-8") as raw_file,
            validation_path.open(
                "w", newline="", encoding="utf-8"
            ) as validation_file,
            plan_audit_path.open(
                "w", newline="", encoding="utf-8"
            ) as plan_file,
        ):

            raw_writer = csv.DictWriter(
                raw_file, fieldnames=RUN_COLUMNS
            )
            raw_writer.writeheader()

            validation_writer = csv.DictWriter(
                validation_file,
                fieldnames=VALIDATION_COLUMNS,
            )
            validation_writer.writeheader()

            plan_writer = csv.DictWriter(
                plan_file,
                fieldnames=[
                    "dataset",
                    "key",
                    "strategy",
                    "plan_file",
                    "broadcast_hash_join",
                    "sort_merge_join",
                    "plan_check",
                ],
            )
            plan_writer.writeheader()

            group_counter = 0

            for dataset in sorted(by_dataset):

                print(f"\n========== DATASET: {dataset} ==========")

                sales_path = (
                    DATA_ROOT / dataset / "store_sales.parquet"
                )

                customer_path = (
                    DATA_ROOT / "tpcds-sf1" / "customer.parquet"
                )

                if not sales_path.exists():
                    raise FileNotFoundError(sales_path)

                if not customer_path.exists():
                    raise FileNotFoundError(customer_path)

                # Read only the required join key.
                sales = (
                    spark.read.parquet(str(sales_path))
                    .select(
                        F.col("ss_customer_sk").alias(
                            "customer_key"
                        )
                    )
                    .filter(F.col("customer_key").isNotNull())
                    .persist(StorageLevel.MEMORY_AND_DISK)
                )

                customers = (
                    spark.read.parquet(str(customer_path))
                    .select(
                        F.col("c_customer_sk").alias(
                            "customer_key"
                        )
                    )
                    .filter(F.col("customer_key").isNotNull())
                )

                total_rows = sales.count()

                # Verify dimension uniqueness.
                duplicates = (
                    customers.groupBy("customer_key")
                    .count()
                    .filter(F.col("count") > 1)
                    .limit(1)
                    .count()
                )

                if duplicates:
                    raise RuntimeError(
                        "Customer dimension has duplicate keys."
                    )

                target_rows = max(
                    1,
                    math.ceil(total_rows / PARTITIONS),
                )

                print("Input rows:", total_rows)
                print("Target rows:", target_rows)
                print("Oracle groups:", len(by_dataset[dataset]))

                # Materialize customer rows once as a compact input.
                dataset_keys = by_dataset[dataset]

                for oracle in dataset_keys:

                    group_counter += 1

                    key = oracle["key"]
                    key_value = int(key)

                    exact_frequency = int(
                        oracle["exact_frequency"]
                    )

                    expected_input_rows = int(
                        oracle["input_rows"]
                    )

                    if expected_input_rows != total_rows:
                        raise RuntimeError(
                            f"Oracle input row mismatch for "
                            f"{dataset}, key={key}: "
                            f"{expected_input_rows} != {total_rows}"
                        )

                    print(
                        f"\n--- GROUP {group_counter}/"
                        f"{len(oracle_rows)}: "
                        f"{dataset}, key={key} ---"
                    )

                    # Filter and materialize this key only once.
                    key_sales = (
                        sales.filter(
                            F.col("customer_key") == F.lit(key_value)
                        )
                        .persist(StorageLevel.MEMORY_AND_DISK)
                    )

                    cache_group_id = (
                        f"bd03key.{dataset}.{key}.input_cache"
                    )

                    set_group(
                        spark,
                        cache_group_id,
                        f"Materialize input group {dataset} key={key}",
                    )

                    observed_frequency = key_sales.count()

                    if observed_frequency != exact_frequency:
                        raise RuntimeError(
                            f"Exact frequency mismatch for "
                            f"{dataset}, key={key}: "
                            f"Oracle={exact_frequency}, "
                            f"Spark={observed_frequency}"
                        )

                    # Reference aggregation, computed once.
                    reference = (
                        key_sales.join(
                            customers,
                            on="customer_key",
                            how="inner",
                        )
                        .groupBy("customer_key")
                        .agg(
                            F.count(F.lit(1)).alias("sales_rows")
                        )
                    )

                    reference_rows = reference.collect()
                    expected = normalize_result(reference_rows)

                    # Rotate strategy execution order across keys.
                    shift = (group_counter - 1) % len(STRATEGIES)

                    ordered_strategies = (
                        STRATEGIES[shift:] + STRATEGIES[:shift]
                    )

                    for order, strategy in enumerate(
                        ordered_strategies, start=1
                    ):

                        print(
                            f"Strategy {order}/{len(STRATEGIES)}: "
                            f"{strategy}"
                        )

                        # ------------------------------------------------
                        # One independent correctness validation
                        # ------------------------------------------------

                        validation_group_id = (
                            f"bd03key.{dataset}.{key}."
                            f"{strategy}.validation"
                        )

                        set_group(
                            spark,
                            validation_group_id,
                            f"Validate {strategy}, {dataset}, key={key}",
                        )

                        candidate = build_result(
                            strategy,
                            key_sales,
                            customers,
                            target_rows,
                        )

                        plan_text = (
                            candidate._jdf.queryExecution()
                            .executedPlan()
                            .toString()
                        )

                        plan_rel = (
                            Path("physical_plans")
                            / dataset
                            / f"key_{key}"
                            / f"{strategy}.txt"
                        )

                        plan_path = OUT / plan_rel
                        plan_path.parent.mkdir(
                            parents=True, exist_ok=True
                        )
                        plan_path.write_text(
                            plan_text, encoding="utf-8"
                        )

                        candidate_rows = candidate.collect()
                        actual = normalize_result(candidate_rows)

                        mismatches = mismatch_count(
                            expected, actual
                        )

                        broadcast_join = (
                            "BroadcastHashJoin" in plan_text
                        )

                        sort_merge_join = (
                            "SortMergeJoin" in plan_text
                        )

                        plan_check = "PASS"

                        if (
                            strategy == "BROADCAST_JOIN"
                            and not broadcast_join
                        ):
                            plan_check = "FAIL"
                            failed = True

                        if (
                            strategy != "BROADCAST_JOIN"
                            and not sort_merge_join
                        ):
                            plan_check = "CHECK"

                        validation_status = (
                            "PASS" if mismatches == 0 else "FAIL"
                        )

                        if mismatches:
                            failed = True

                        write_row(
                            validation_writer,
                            validation_file,
                            {
                                "dataset": dataset,
                                "key": key,
                                "strategy": strategy,
                                "reference_groups": len(expected),
                                "candidate_groups": len(actual),
                                "correctness_mismatches": mismatches,
                                "validation_status": validation_status,
                            },
                        )

                        plan_record = {
                            "dataset": dataset,
                            "key": key,
                            "strategy": strategy,
                            "plan_file": str(plan_rel),
                            "broadcast_hash_join": broadcast_join,
                            "sort_merge_join": sort_merge_join,
                            "plan_check": plan_check,
                        }

                        write_row(
                            plan_writer, plan_file, plan_record
                        )

                        print(
                            "Validation:",
                            validation_status,
                            "| mismatches:",
                            mismatches,
                            "| plan:",
                            plan_check,
                        )

                        if mismatches or plan_check == "FAIL":
                            raise RuntimeError(
                                f"Validation/plan failure: "
                                f"{dataset}, key={key}, "
                                f"{strategy}"
                            )

                        # ------------------------------------------------
                        # One warm-up + five measured runs
                        # ------------------------------------------------

                        run_types = (
                            [("WARMUP", 0)]
                            + [
                                ("MEASURED", i)
                                for i in range(1, MEASURED_RUNS + 1)
                            ]
                        )

                        measured_times = []

                        for run_type, run_number in run_types:

                            job_group_id = (
                                f"bd03key.{dataset}.key{key}."
                                f"{strategy}.{run_type.lower()}."
                                f"{run_number}"
                            )

                            set_group(
                                spark,
                                job_group_id,
                                f"{run_type} {strategy} "
                                f"{dataset} key={key}",
                            )

                            start = time.perf_counter()

                            run_result = build_result(
                                strategy,
                                key_sales,
                                customers,
                                target_rows,
                            )

                            result_rows = run_result.collect()

                            elapsed = (
                                time.perf_counter() - start
                            )

                            actual_run = normalize_result(
                                result_rows
                            )

                            run_mismatches = mismatch_count(
                                expected, actual_run
                            )

                            if run_mismatches:
                                failed = True
                                raise RuntimeError(
                                    f"Run correctness failure: "
                                    f"{dataset}, key={key}, "
                                    f"{strategy}, {run_type}, "
                                    f"{run_number}"
                                )

                            groups, joined_rows, max_group = (
                                result_statistics(result_rows)
                            )

                            record = {
                                "dataset": dataset,
                                "key": key,
                                "exact_frequency": exact_frequency,
                                "frequency_share": float(
                                    oracle["frequency_share"]
                                ),
                                "strategy": strategy,
                                "run_type": run_type,
                                "run_number": run_number,
                                "job_group_id": job_group_id,
                                "elapsed_seconds": round(
                                    elapsed, 8
                                ),
                                "result_groups": groups,
                                "joined_rows": joined_rows,
                                "max_group_rows": max_group,
                                "correctness_mismatches": 0,
                                "validation_status": "PASS",
                                "input_rows": total_rows,
                                "target_rows": target_rows,
                                "partitions": PARTITIONS,
                                "salt_buckets": SALT_BUCKETS,
                                "timing_scope": (
                                    "join_and_aggregation_on_"
                                    "materialized_key_subset"
                                ),
                                "plan_file": str(plan_rel),
                            }

                            write_row(
                                raw_writer,
                                raw_file,
                                record,
                            )

                            if run_type == "MEASURED":
                                measured_times.append(elapsed)

                            print(
                                run_type,
                                run_number,
                                "seconds:",
                                round(elapsed, 5),
                                "| result groups:",
                                groups,
                            )

                        # Strategy summary for this key.
                        values = sorted(measured_times)

                        summary_rows.append({
                            "dataset": dataset,
                            "key": key,
                            "exact_frequency": exact_frequency,
                            "frequency_share": float(
                                oracle["frequency_share"]
                            ),
                            "strategy": strategy,
                            "measured_runs": len(values),
                            "median_seconds": statistics.median(
                                values
                            ),
                            "q1_seconds": quantile(values, 0.25),
                            "q3_seconds": quantile(values, 0.75),
                            "min_seconds": min(values),
                            "max_seconds": max(values),
                            "all_runs_correct": True,
                        })

                    key_sales.unpersist(blocking=True)

                sales.unpersist(blocking=True)

        # ------------------------------------------------------------
        # Summary by key and strategy
        # ------------------------------------------------------------

        if failed:
            raise RuntimeError(
                "One or more validation checks failed. "
                "No exhaustive winners will be declared."
            )

        summary_path = OUT / "per_key_group_strategy_summary.csv"

        with summary_path.open(
            "w", newline="", encoding="utf-8"
        ) as f:
            writer = csv.DictWriter(
                f, fieldnames=SUMMARY_COLUMNS
            )
            writer.writeheader()
            writer.writerows(summary_rows)

        # ------------------------------------------------------------
        # Exhaustive best strategy per key
        # ------------------------------------------------------------

        grouped = defaultdict(list)

        for row in summary_rows:
            grouped[
                (row["dataset"], row["key"])
            ].append(row)

        winner_rows = []

        for (dataset, key), rows in sorted(grouped.items()):

            if len(rows) != len(STRATEGIES):
                raise RuntimeError(
                    f"Incomplete strategy set for {dataset}, key={key}"
                )

            ranked = sorted(
                rows,
                key=lambda x: x["median_seconds"],
            )

            best = ranked[0]
            second = ranked[1]

            improvement = (
                (second["median_seconds"] - best["median_seconds"])
                / second["median_seconds"] * 100.0
                if second["median_seconds"] > 0
                else 0.0
            )

            winner_rows.append({
                "dataset": dataset,
                "key": key,
                "exact_frequency": best["exact_frequency"],
                "frequency_share": best["frequency_share"],
                "exhaustive_best_strategy": best["strategy"],
                "best_median_seconds": best["median_seconds"],
                "second_best_strategy": second["strategy"],
                "second_best_median_seconds": second["median_seconds"],
                "improvement_vs_second_best_percent": improvement,
                "correctness_status": "PASS",
            })

        winner_path = (
            OUT / "per_key_group_exhaustive_best.csv"
        )

        with winner_path.open(
            "w", newline="", encoding="utf-8"
        ) as f:
            writer = csv.DictWriter(
                f, fieldnames=WINNER_COLUMNS
            )
            writer.writeheader()
            writer.writerows(winner_rows)

        print("\n========== FINAL VALIDATION ==========")
        print("Oracle groups:", len(oracle_rows))
        print("Strategy summaries:", len(summary_rows))
        print("Expected summaries:", len(oracle_rows) * 4)
        print("Exhaustive winners:", len(winner_rows))

        print("\n========== EXHAUSTIVE BEST STRATEGIES ==========")

        for row in winner_rows:
            print(
                row["dataset"],
                "| key =", row["key"],
                "| best =", row["exhaustive_best_strategy"],
                "| median =", round(
                    row["best_median_seconds"], 6
                ),
                "s",
            )

        print("\nSaved directory:", OUT)
        print("PASS: all per-key-group benchmark results validated.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
