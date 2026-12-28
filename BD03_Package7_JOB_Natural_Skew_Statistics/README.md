# BD-03 Package 7 — JOB Natural-Skew Aggregation Validation

## Purpose

Run full-table natural-key aggregation benchmarks on the user's local JOB/IMDB Parquet data:

- `movie_info.info_type_id`
- `movie_companies.company_id`
- `movie_keyword.keyword_id`

Compare Spark's normal `GROUP BY key, COUNT(*)` with two-stage aggregation salting based on sampled and exact (Oracle diagnostic) heavy-key sets.

## Method

- Spark 3.5.7, local WSL execution (`local[4]`), 36 SQL shuffle partitions.
- 15% sample, top 1% of sampled distinct keys (capped at 5,000 keys) for sampled heavy-key selection.
- Eight salt buckets. Row IDs are generated once and cached; heavy-key rows receive a deterministic salt derived from the row ID. Other keys use salt zero.
- One warm-up and five measured runs per strategy and table. Measured strategy order rotates across run numbers to reduce fixed-order bias.
- Exact output equivalence is checked with bidirectional `EXCEPT ALL` for both salted strategies against the default aggregation.
- Paired exact Wilcoxon signed-rank comparisons against default, followed by Holm correction across six comparisons.
- Source reading, caching, full-frequency profile and sample-based key detection are outside the timed aggregation window; this is stated in the output.

## Important interpretation limits

This package measures JOB natural-key aggregations on a single WSL machine. It does not establish multi-node scaling. The salt operation is an aggregation-specific extension, not the original BPAG algorithm, not a JVM Partitioner modification, and not a Catalyst rule. Oracle-salted results are diagnostic and must not be represented as deployable sampled-selector performance.

## Install

Extract the ZIP directly into:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT`

Expected folder:

`PROJECT/BD03_Package7_JOB_Natural_Skew_Statistics`

## Run in WSL Ubuntu

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package7_JOB_Natural_Skew_Statistics/run_package7.sh
```

## Outputs

`results/job_natural_skew_aggregation_v1/run_<timestamp>/`

- `package7_summary.json`
- `package7_report.txt`
- `job_natural_skew_profile.csv`
- `heavy_key_detection.csv`
- `strategy_runs.csv`
- `strategy_summary.csv`
- `correctness_validation.csv`
- `statistical_tests.csv`

Spark event logs are saved under:

`logs/spark-events-local/job_natural_skew_aggregation_v1/run_<timestamp>/`

## Inspect

```bash
LATEST="$(find results/job_natural_skew_aggregation_v1 -maxdepth 1 -type d -name 'run_*' | sort | tail -1)"
cat "$LATEST/package7_summary.json"
cat "$LATEST/package7_report.txt"
cat "$LATEST/job_natural_skew_profile.csv"
cat "$LATEST/heavy_key_detection.csv"
cat "$LATEST/strategy_summary.csv"
cat "$LATEST/correctness_validation.csv"
cat "$LATEST/statistical_tests.csv"
find logs/spark-events-local/job_natural_skew_aggregation_v1 -type f
```

Do not delete earlier package outputs. Keep the raw run CSVs for final statistical reporting.
