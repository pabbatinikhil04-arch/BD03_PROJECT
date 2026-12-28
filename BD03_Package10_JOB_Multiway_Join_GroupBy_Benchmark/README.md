# BD-03 Package 10 — JOB Multiway Join + GROUP BY Benchmark

## Purpose

Package 9 successfully found six bounded shared rank-heavy `movie_id` candidates and completed pairwise salted-join correctness checks. Its pasted execution log contains one impossible negative duration (`-1.235s`) for `cast_info × movie_info / SPARK_DEFAULT_JOIN / measured run 3`. Package 9 used `datetime.now().timestamp()` differences for elapsed time, which can be corrupted by wall-clock adjustments. Treat that single timing value as invalid; do not use it in performance summaries or significance tests.

Package 10 addresses two gaps:

1. Re-runs Package 9's six bounded pairwise candidates using `time.perf_counter()` (monotonic elapsed-time measurement), exact recounts, aggregate count/token checks, one warm-up and five measured runs.
2. Executes bounded real JOB 3-way and 4-way join chains followed by `GROUP BY`, with exact grouped-output validation across five strategies.

## Multiway workloads and strategies

Workloads:
- `3WAY_INFO_TYPE`: `cast_info ⋈ movie_info ⋈ movie_keyword`, grouped by `info_type_id`.
- `4WAY_KEYWORD`: the four-table chain, grouped by `keyword_id`.
- `4WAY_COMPANY`: the four-table chain, grouped by `company_id`.

Strategies:
- `DEFAULT`: ordinary equality joins and GROUP BY.
- `AQE`: same join logic with Spark Adaptive Query Execution enabled.
- `BROADCAST`: broadcast hints on the bounded right-side inputs.
- `REPARTITION`: repartition bounded inputs by `movie_id` before joining.
- `SALTED`: assign the `cast_info` rows to deterministic salt buckets and replicate the other joined inputs to every bucket. Each complete join tuple is emitted once; final GROUP BY removes the temporary salt.

All strategies run on identical selected movie IDs. Inputs are filtered and cached before timed query runs. Only the grouped aggregate outputs are collected for equality/checksum validation; raw multiway join output rows are not collected.

## Safe input selection

Package 10 first reads the latest `results/job_workload_completion_v1/run_*/selected_safe_movie_ids.csv` created by Package 2. If that file is absent or contains fewer than three IDs, it recomputes exact per-movie frequencies and selects low-cardinality common IDs. Before running, it re-counts each table's selected rows and applies:
- Per-movie 4-way product cap: 1,000,000 rows.
- Total selected 3-way estimate cap: 3,000,000 rows.
- Total selected 4-way estimate cap: 3,000,000 rows.

If the exact recount violates any guard, the package stops before the join benchmark.

## Timing correction

All elapsed times use `time.perf_counter()`. Any zero or negative duration is rejected. Package 9's negative wall-clock timing must not be silently retained as a valid observation. Package 10 writes separate corrected pairwise recheck CSVs.

## Requirements

- Project root: `D:\SEM6\BIG DATA ANALYTICS\PROJECT`
- JOB Parquet directories: `data/dataset/job-imdb/parquet_named/{cast_info,movie_info,movie_keyword,movie_companies}`
- Ubuntu 22.04 / WSL2, Python 3.10+, Spark 3.5.x, Java 17
- No pip dependencies beyond PySpark already supplied by the Spark installation

## Run

From WSL Ubuntu:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package10_JOB_Multiway_Join_GroupBy_Benchmark/run_package10.sh
```

## Outputs

`results/job_multiway_groupby_v1/run_YYYYMMDD_HHMMSS/`

- `package10_summary.json`
- `package10_report.txt`
- `selected_safe_movie_ids.csv`
- `cardinality_estimates.csv`
- `multiway_benchmark_runs.csv`
- `multiway_benchmark_summary.csv`
- `multiway_correctness_validation.csv`
- `package9_pairwise_timer_recheck_runs.csv`
- `package9_pairwise_timer_recheck_summary.csv`
- `physical_plans/`

Event logs:
`logs/spark-events-local/job_multiway_groupby_v1/`

## Interpretation limits

- This is bounded JOB evidence on one WSL machine using local Spark execution; it does not establish multi-node scaling.
- It is a PySpark/DataFrame benchmark, not a Catalyst optimizer rule or JVM shuffle Partitioner implementation.
- The salted multiway join is a project extension for testing skew handling, not a faithful reproduction of BPAG.
- Performance outcomes must be evaluated from the newly generated CSVs; no strategy is assumed to win.


## Package 10 fixed launcher note

The fixed build resolves `package10_core` directly from this package's own `scripts` directory. This avoids a Python import collision when the project root also contains a different top-level `scripts` directory. The launcher also changes into the package directory before running tests. No benchmark strategy, workload definition, safety cap, or result calculation was changed by this import fix.
