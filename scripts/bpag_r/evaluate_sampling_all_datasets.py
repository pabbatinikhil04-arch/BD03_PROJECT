import sys
import csv
from pathlib import Path
from collections import Counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from src.bpag_r.bpag_r_core import step_size_sample

DATASETS = [
    "tpcds-sf1",
    "zipf-0.5",
    "zipf-1.0",
    "zipf-1.5",
    "zipf-2.0",
]

RATES = (0.03, 0.15)
SEEDS = (42, 43, 44, 45, 46)
KEY_COLUMN = "ss_customer_sk"

OUTPUT_DIR = ROOT / "results/bpag_r/sampling_error"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("BPAG-R Multi-Dataset Sampling Evaluation")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def sample_partition(partition_id, iterator, rate, seed):
    keys = [
        str(row[KEY_COLUMN])
        for row in iterator
        if row[KEY_COLUMN] is not None
    ]

    if not keys:
        return

    # Different deterministic random stream for each partition.
    partition_seed = seed + partition_id * 1000003

    sampled, sample_count = step_size_sample(
        [keys],
        sample_rate=rate,
        mu1=0.6,
        mu2=0.6,
        seed=partition_seed
    )

    yield dict(sampled), sample_count, len(keys)


summary_rows = []
detail_rows = []

for dataset in DATASETS:
    print(f"\n========== DATASET: {dataset} ==========", flush=True)

    data_path = ROOT / f"data/dataset/{dataset}/store_sales.parquet"
    count_dir = ROOT / f"results/exact_key_counts/{dataset}"
    count_file = next(count_dir.glob("part-*.csv"))

    exact = {}
    with open(count_file, newline="") as f:
        reader = csv.DictReader(f)

        if KEY_COLUMN not in reader.fieldnames or "key_count" not in reader.fieldnames:
            raise ValueError(
                f"Unexpected exact-count schema in {count_file}: "
                f"{reader.fieldnames}"
            )

        for row in reader:
            if row[KEY_COLUMN] not in ("", "null", "None"):
                exact[str(row[KEY_COLUMN])] = int(row["key_count"])

    total_exact = sum(exact.values())

    df = (
        spark.read.parquet(str(data_path))
        .select(KEY_COLUMN)
        .filter(col(KEY_COLUMN).isNotNull())
    )

    source_total = df.count()

    if source_total != total_exact:
        raise ValueError(
            f"{dataset}: source rows {source_total} != exact total {total_exact}"
        )

    top10 = sorted(exact.items(), key=lambda x: -x[1])[:10]
    top100 = sorted(exact.items(), key=lambda x: -x[1])[:100]

    for rate in RATES:
        for seed in SEEDS:
            print(
                f"{dataset}: rate={rate}, seed={seed}",
                flush=True
            )

            partials = (
                df.rdd
                .mapPartitionsWithIndex(
                    lambda pid, it, r=rate, s=seed:
                        sample_partition(pid, it, r, s)
                )
                .collect()
            )

            sampled_counts = Counter()
            sampled_total = 0
            processed_rows = 0

            for counts, sample_count, partition_rows in partials:
                sampled_counts.update(counts)
                sampled_total += sample_count
                processed_rows += partition_rows

            if processed_rows != source_total:
                raise ValueError(
                    f"{dataset}: processed {processed_rows}, "
                    f"expected {source_total}"
                )

            estimated = {
                key: count / rate
                for key, count in sampled_counts.items()
            }

            squared_error_sum = sum(
                (estimated.get(key, 0.0) - true_count) ** 2
                for key, true_count in exact.items()
            )

            mse = squared_error_sum / len(exact)
            rmse = mse ** 0.5

            def mean_relative_error(items):
                return sum(
                    abs(estimated.get(key, 0.0) - true_count) / true_count
                    for key, true_count in items
                ) / len(items)

            top10_error = mean_relative_error(top10)
            top100_error = mean_relative_error(top100)

            actual_rate = sampled_total / source_total

            summary_rows.append({
                "dataset": dataset,
                "configured_rate": rate,
                "seed": seed,
                "source_rows": source_total,
                "sampled_rows": sampled_total,
                "actual_sampling_rate": actual_rate,
                "distinct_exact_keys": len(exact),
                "distinct_sampled_keys": len(sampled_counts),
                "MSE": mse,
                "RMSE": rmse,
                "top10_mean_relative_error": top10_error,
                "top100_mean_relative_error": top100_error
            })

            for key, true_count in top100:
                estimate = estimated.get(key, 0.0)
                detail_rows.append({
                    "dataset": dataset,
                    "configured_rate": rate,
                    "seed": seed,
                    "key": key,
                    "exact_frequency": true_count,
                    "sampled_frequency": sampled_counts.get(key, 0),
                    "estimated_frequency": estimate,
                    "relative_error": abs(estimate - true_count) / true_count
                })

            print(
                f"actual_rate={actual_rate:.5f}, "
                f"sampled={sampled_total}, "
                f"RMSE={rmse:.3f}, "
                f"top10_error={top10_error:.4f}, "
                f"top100_error={top100_error:.4f}",
                flush=True
            )

    df.unpersist()

summary_file = OUTPUT_DIR / "all_datasets_sampling_summary.csv"
detail_file = OUTPUT_DIR / "all_datasets_sampling_top100.csv"

with open(summary_file, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=summary_rows[0].keys())
    writer.writeheader()
    writer.writerows(summary_rows)

with open(detail_file, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=detail_rows[0].keys())
    writer.writeheader()
    writer.writerows(detail_rows)

spark.stop()

print("\n========== ALL DATASETS COMPLETED ==========")
print("Summary:", summary_file)
print("Top-key details:", detail_file)
print("Total experiment runs:", len(summary_rows))
