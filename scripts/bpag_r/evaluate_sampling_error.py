import sys
import csv
from pathlib import Path
from collections import Counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from src.bpag_r.bpag_r_core import step_size_sample

DATA_PATH = ROOT / "data/dataset/zipf-1.0/store_sales.parquet"
COUNT_DIR = ROOT / "results/exact_key_counts/zipf-1.0"
OUTPUT_DIR = ROOT / "results/bpag_r/sampling_error"

COUNT_FILE = next(COUNT_DIR.glob("part-*.csv"))

# Load full-scan ground-truth frequencies.
exact = {}
with open(COUNT_FILE, newline="") as f:
    reader = csv.DictReader(f)
    for row in reader:
        exact[row["ss_customer_sk"]] = int(row["key_count"])

total_exact = sum(exact.values())

spark = (
    SparkSession.builder
    .appName("BPAG-R Sampling Error Evaluation")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Read the original rows, retaining the observed row order within partitions.
df = (
    spark.read.parquet(str(DATA_PATH))
    .select("ss_customer_sk")
    .filter(col("ss_customer_sk").isNotNull())
)

# Verify the source and exact-count totals agree.
source_total = df.count()

if source_total != total_exact:
    raise ValueError(
        f"Row-count mismatch: source={source_total}, exact={total_exact}"
    )

def sample_one_partition(iterator, sample_rate, seed):
    keys = [str(row["ss_customer_sk"]) for row in iterator]
    if not keys:
        return

    sampled, sample_count = step_size_sample(
        [keys],
        sample_rate=sample_rate,
        mu1=0.6,
        mu2=0.6,
        seed=seed
    )

    yield (dict(sampled), sample_count, len(keys))


summary_path = OUTPUT_DIR / "sampling_error_summary.csv"
detail_path = OUTPUT_DIR / "sampling_error_top_keys.csv"

summary_rows = []
detail_rows = []

for rate in (0.03, 0.15):
    for seed in (42, 43, 44, 45, 46):
        print(f"\nRunning rate={rate}, seed={seed}", flush=True)

        partials = (
            df.rdd
            .mapPartitions(
                lambda it, r=rate, s=seed:
                    sample_one_partition(it, r, s)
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
            raise ValueError("Not all source rows were processed.")

        # Apply the current estimator exactly as implemented.
        estimated = {
            key: count / rate
            for key, count in sampled_counts.items()
        }

        # Missing keys have an estimated frequency of zero.
        squared_errors = []
        for key, true_count in exact.items():
            estimate = estimated.get(key, 0.0)
            squared_errors.append((estimate - true_count) ** 2)

        mse = sum(squared_errors) / len(squared_errors)
        rmse = mse ** 0.5

        top10 = sorted(exact.items(), key=lambda x: -x[1])[:10]
        top100 = sorted(exact.items(), key=lambda x: -x[1])[:100]

        def mean_relative_error(items):
            errors = []
            for key, true_count in items:
                estimate = estimated.get(key, 0.0)
                errors.append(abs(estimate - true_count) / true_count)
            return sum(errors) / len(errors)

        top10_error = mean_relative_error(top10)
        top100_error = mean_relative_error(top100)

        actual_rate = sampled_total / source_total

        summary_rows.append({
            "configured_rate": rate,
            "seed": seed,
            "source_rows": source_total,
            "sampled_rows": sampled_total,
            "actual_sampling_rate": actual_rate,
            "distinct_sampled_keys": len(sampled_counts),
            "distinct_exact_keys": len(exact),
            "MSE": mse,
            "RMSE": rmse,
            "top10_mean_relative_error": top10_error,
            "top100_mean_relative_error": top100_error
        })

        for key, true_count in top100:
            estimate = estimated.get(key, 0.0)
            detail_rows.append({
                "configured_rate": rate,
                "seed": seed,
                "key": key,
                "exact_frequency": true_count,
                "sampled_frequency": sampled_counts.get(key, 0),
                "estimated_frequency": estimate,
                "relative_error": abs(estimate - true_count) / true_count
            })

        print(
            f"Actual rate={actual_rate:.5f} | "
            f"sampled={sampled_total} | "
            f"MSE={mse:.3f} | RMSE={rmse:.3f} | "
            f"Top10 error={top10_error:.4f} | "
            f"Top100 error={top100_error:.4f}",
            flush=True
        )

with open(summary_path, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=summary_rows[0].keys())
    writer.writeheader()
    writer.writerows(summary_rows)

with open(detail_path, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=detail_rows[0].keys())
    writer.writeheader()
    writer.writerows(detail_rows)

spark.stop()

print("\n========== EXPERIMENT COMPLETE ==========")
print("Summary:", summary_path)
print("Top-key details:", detail_path)
print("Total runs:", len(summary_rows))
