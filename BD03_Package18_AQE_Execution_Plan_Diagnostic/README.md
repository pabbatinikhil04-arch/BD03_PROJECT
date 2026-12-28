# BD-03 Package 18 — AQE Execution-Plan Diagnostic

## Why this package exists
Package 17 found AQE fastest in all nine bounded JOB pairwise workloads, while selective salting did not win. Package 18 tests whether this is associated with broadcast joins, shuffle coalescing, or skew-join plan changes.

## Workloads and policies
Uses the existing Package 14 `cohort_profile.csv`, with the three cohorts and the same eight movie IDs per cohort. Executes `cast_info` joined to each of `movie_info`, `movie_keyword`, and `movie_companies` (nine pairwise workloads).

Six Spark configurations are compared:

1. `AQE_DEFAULT`
2. `AQE_SKEW_OFF`
3. `AQE_COALESCE_OFF`
4. `AQE_BROADCAST_OFF`
5. `AQE_SORTMERGE_SKEW_SENSITIVE` (broadcast disabled; 16KB skew threshold and advisory size; factor 2)
6. `STATIC_SORTMERGE` (AQE and broadcast disabled)

Each configuration gets one warmup and five measured repetitions. Each run checks the per-movie join-count signature against the first strategy's output. The final executed plan text and plan feature flags are saved.

## Import-path hardening in this fixed release
The test module resolves `scripts/package18_core.py` relative to its own file and imports
`package18_core` directly. This avoids collisions with unrelated Python packages named
`scripts`. The runner also performs an explicit import preflight before starting tests or Spark.

## Run
From Windows CMD, extract the ZIP to `D:\SEM6\BIG DATA ANALYTICS\PROJECT`, then open WSL Ubuntu 22.04 and run:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package18_AQE_Execution_Plan_Diagnostic/run_package18.sh
```

If Spark is installed elsewhere:

```bash
SPARK_SUBMIT="/path/to/spark-submit" bash BD03_Package18_AQE_Execution_Plan_Diagnostic/run_package18.sh
```

## Outputs
Created under `results/aqe_execution_plan_diagnostic_v1/run_*/`:

- `package18_summary.json`
- `package18_report.txt`
- `run_timings.csv`
- `strategy_summary.csv`
- `correctness.csv`
- `execution_plans.csv`
- `plan_features.csv`

## Interpretation limits
This is a configuration and final physical-plan diagnostic, not a mitigation selector or end-to-end multiway benchmark. Workloads are selected-key pairwise joins on single-node WSL Spark. The lowered skew threshold is diagnostic only, not a recommended production configuration. It can show whether Spark marks skewed shuffle partitions in these small workloads; absence of the marker does not prove AQE cannot handle skew in larger data.
