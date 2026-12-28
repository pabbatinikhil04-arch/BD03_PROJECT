# BD-03 Package 12 — Expanded JOB Workload Matrix

## Purpose
Package 11 showed that three bounded JOB workload classes are insufficient for credible selector calibration. Package 12 expands the real JOB workload evidence using three disjoint movie-ID cohorts selected from a deterministic hash sample of the common keys. The cohorts target low, middle, and high estimated four-way join expansion.

## What it runs
- Profiles the four real JOB Parquet tables: `cast_info`, `movie_info`, `movie_keyword`, and `movie_companies`.
- Counts rows per `movie_id`, forms the intersection of keys present in all four tables, and creates a deterministic hash sample (default maximum 6,000 candidates).
- Builds up to three disjoint cohorts: `LOW_EXPANSION`, `MID_EXPANSION`, and `HIGH_EXPANSION`.
- Each cohort targets 8 movie IDs (minimum 3), with a per-ID estimated four-way cap of 1,000,000 and a per-cohort four-way cap of 3,000,000.
- Executes six query templates: 3-way and 4-way join chains grouped by `info_type_id`, `keyword_id`, and `company_id` where the source table is part of the join.
- Compares `DEFAULT`, `AQE`, `BROADCAST`, `REPARTITION`, and `SALTED`.
- Runs one warmup and five measured runs per strategy/workload instance.
- Validates grouped aggregate outputs with exact normalized rows and SHA-256 checksums.
- Saves physical plans, cohort profiles, workload features, raw timings, summary timings, and correctness validations.

## Run
From WSL Ubuntu:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package12_Expanded_JOB_Workload_Matrix/run_package12.sh
```

The run writes to `results/job_expanded_multiway_v1/run_<UTC timestamp>/` and event logs to `logs/spark-events-local/job_expanded_multiway_v1/`.

## Output files
- `package12_summary.json`
- `package12_report.txt`
- `cohort_profile.csv`
- `cohort_summary.csv`
- `workload_features.csv`
- `multiway_benchmark_runs.csv`
- `multiway_benchmark_summary.csv`
- `multiway_correctness_validation.csv`
- `physical_plans/*.txt`

## Important interpretation limits
- The cohorts are sampled from common movie IDs; they are not exhaustive scans of all possible JOB query plans.
- Per-movie cardinality estimates use the exact product of row counts for equality joins on `movie_id`; these estimates rely on the query's join-key structure.
- The benchmark is bounded and single-node (`local[4]`). It is not multi-node evidence.
- `SALTED` is a PySpark implementation that salts the `movie_id` join by distributing left-side rows and replicating right-side rows. It is not BPAG-R.
- The package does not implement a Catalyst/JVM rule and does not claim to train or validate the final selector.
- Runtime comparisons remain sensitive to local cache, filesystem, JVM, and machine load. Preserve raw runs and interpret medians and distributions; do not cherry-pick.

## Resource defaults
`local[4]`, driver memory `2g`, 36 shuffle partitions, 8 salt buckets, cohort size 8. These are conservative defaults for the current local WSL setup. Do not increase caps without checking memory and output cardinality first.
