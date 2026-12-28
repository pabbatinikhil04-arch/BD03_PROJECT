# BD-03 Package 2 — JOB/IMDB Multiway Join + Natural-Skew Workloads

This package creates three bounded Spark SQL workloads over the existing JOB/IMDB Parquet tables:

1. 3-way `cast_info JOIN movie_info JOIN movie_keyword`, grouped by `info_type_id`.
2. 4-way join of all four tables, grouped by `keyword_id`.
3. 4-way join of all four tables, grouped by `company_id`.

It first discovers common `movie_id` values and estimates per-key join cardinalities using the product of each table's per-movie frequencies. It selects a bounded ID set only when the per-ID and total 4-way estimates satisfy hard limits. Defaults are 1,000,000 estimated rows per ID and 3,000,000 estimated rows total. If too few IDs satisfy the limits, the script stops rather than silently increasing them.

## Required existing data

Expected paths:

- `data/dataset/job-imdb/parquet_named/cast_info.parquet`
- `data/dataset/job-imdb/parquet_named/movie_info.parquet`
- `data/dataset/job-imdb/parquet_named/movie_keyword.parquet`
- `data/dataset/job-imdb/parquet_named/movie_companies.parquet`

Required columns:

- `movie_id` in all four tables
- `person_id` in `cast_info`
- `info_type_id` in `movie_info`
- `keyword_id` in `movie_keyword`
- `company_id` in `movie_companies`

The program checks these columns and stops with a diagnostic if the schema differs.

## Run in Ubuntu WSL

From the project root:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package2_JOB_Multiway_Workloads/run_package2.sh
```

The launcher uses the current `spark-submit` if present; otherwise it searches common installation locations and configures `SPARK_HOME`. It runs with `local[4]` and 2 GB driver memory. No pip install is required.

## Run from Windows CMD

```cmd
cd /d "D:\SEM6\BIG DATA ANALYTICS\PROJECT"
BD03_Package2_JOB_Multiway_Workloads\run_package2.cmd
```

## Optional safety configuration

Set these in WSL before running:

```bash
export BD03_JOB_CANDIDATE_LIMIT=2000
export BD03_JOB_TARGET_IDS=10
export BD03_JOB_MAX_SINGLE_4WAY_ROWS=1000000
export BD03_JOB_MAX_TOTAL_4WAY_ROWS=3000000
export BD03_JOB_PARTITIONS=10
```

Increase a cardinality limit only after inspecting `candidate_cardinality_estimates.csv` from a previous attempt and confirming that the machine has enough resources. Do not run unbounded JOB joins.

## Output

Each run creates a timestamped directory under `results/job_workload_completion_v1/` with:

- `candidate_cardinality_estimates.csv`
- `selected_safe_movie_ids.csv`
- `job_workload_runs.csv` — one warm-up + five measured runs per workload
- `job_workload_correctness.csv` — checksum and mismatch validation
- `job_workload_summary.csv` — median and IQR
- `job_aggregation_group_distributions.csv`
- three SQL text files and physical plans
- `job_workload_report.txt`
- `job_workload_manifest.json`

Event logs are placed under `logs/spark-events-local/job_workload_completion_v1/`.

## Interpretation limits

- This is bounded JOB/IMDB evidence, not a complete JOB benchmark suite.
- Previous profiling indicates that `movie_id` is relatively weakly skewed. These joins establish shared join-key presence, but do not justify claiming strongly skewed natural `movie_id` joins.
- Natural aggregation skew is represented through `info_type_id`, `keyword_id`, and `company_id`.
- Timing excludes source scanning, candidate selection, and cache materialization; comparisons must use this exact boundary.
- The cardinality product is an exact row-count estimate for equality joins on a single movie_id when there are no additional predicates, provided the per-table counts are correct.
- The package does not implement BPAG-R or a Catalyst selector and does not establish multi-node scaling.

Additional outputs include `job_natural_skew_profiles.csv` and `job_natural_skew_top_keys.csv` for full-table distributions, plus a bounded 500-by-500 self-join using the most frequent `keyword_id` on both sides. This explicitly tests a shared heavy key while avoiding the unbounded multi-billion-row self-join. Its 250,000-row result is a bounded diagnostic, not an estimate of full-table self-join runtime.
