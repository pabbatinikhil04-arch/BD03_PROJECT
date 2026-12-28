# BD-03 Package 17 — Selective Heavy-Key Join Splitting

## Goal
Run an actual Spark SQL join benchmark to test the key weakness surfaced in Package 16: a heavy key assigned to one partition cannot be split by a one-key/one-partition routing adapter.

## Method
- Reuse the latest Package 14 `cohort_profile.csv` (8 selected movie IDs per expansion cohort).
- Run three bounded JOB pairwise joins: `cast_info × movie_info`, `cast_info × movie_keyword`, and `cast_info × movie_companies`.
- Compare `DEFAULT`, `AQE`, and selective heavy-key salting with 2, 4, and 8 buckets.
- Select the top 25% of nonzero left-side `movie_id` keys by exact frequency. This deliberately uses an oracle detector to isolate the split-key mechanism; it is not a deployable pre-execution detector.
- For hot keys, salt left-side rows and replicate matching right-side rows to all salt buckets. Non-hot keys retain salt 0 and are not replicated.
- Validate exact per-movie aggregate join counts and SHA-256 signatures across every repetition.
- Run one warmup and five measured repetitions by default.

## Run
From WSL Ubuntu 22.04:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package17_Selective_Heavy_Key_Splitting_Benchmark/run_package17.sh
```

The script expects Spark 3.5.7 at `$HOME/spark-3.5.7-bin-hadoop3` and JOB Parquet directories under `data/dataset/job-imdb/parquet_named/`. Override with `SPARK_HOME`, `SPARK_SUBMIT`, or `BD03_JOB_PARQUET_ROOT` if needed.

Optional settings:

```bash
BD03_P17_REPETITIONS=5 BD03_P17_WARMUPS=1 BD03_P17_HOT_FRACTION=0.25 BD03_P17_SHUFFLE_PARTITIONS=36 bash BD03_Package17_Selective_Heavy_Key_Splitting_Benchmark/run_package17.sh
```

## Outputs
Writes a new directory under `results/job_heavy_key_splitting_v1/run_*/`:
- `package17_summary.json`, `package17_report.txt`
- `timings.csv`, `strategy_summary.csv`, `comparison.csv`
- `correctness.csv`, `hot_keys.csv`, `workloads.csv`

## Interpretation limits
This is pairwise join benchmarking, not the earlier 3-/4-way multiway experiment. Exact hot-key detection is an oracle diagnostic. Validation compares per-movie aggregate join counts, not materialized joined tuples. The run remains single-node and does not implement Catalyst/JVM integration or claim statistical significance from medians. Preserve all previous result folders.
