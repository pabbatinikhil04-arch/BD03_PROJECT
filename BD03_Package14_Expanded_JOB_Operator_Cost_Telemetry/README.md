# BD-03 Package 14 — Expanded JOB Operator Cost Telemetry

## Purpose

Package 14 repeats the bounded, stratified JOB multiway join + GROUP BY matrix from Package 12, but adds a unique Spark job-group ID to every benchmark action and maps Spark event-log task metrics back to the exact action. The goal is to create aligned, run-level evidence for shuffle, CPU, executor time, GC, spill, peak execution memory, input/output bytes and task imbalance.

This is a measurement package, not a model-training package. The event metrics are **post-execution diagnostics** and must not be used as pre-execution selector inputs. Package 14 compares DEFAULT, AQE, BROADCAST, REPARTITION and SALTED. It does not implement BPAG-R, a Catalyst rule, or multi-node execution.

## Inputs and scope

- Uses the four JOB Parquet directories already present at `data/dataset/job-imdb/parquet_named/{cast_info,movie_info,movie_keyword,movie_companies}`.
- Deterministically samples up to 6,000 eligible common movie IDs, then builds disjoint LOW/MID/HIGH expansion cohorts (default 8 IDs each).
- Uses the same six 3-way/4-way GROUP BY templates and five strategies as Package 12.
- Runs one warmup plus five measured actions per strategy/workload (18 workloads, 540 actions total including warmups).
- Enforces a 1,000,000 estimated rows per movie and 3,000,000 estimated rows per cohort cap by default.
- Requires Spark 3.5.x, Python 3.10+, Java 17, local[4], and 2 GB driver memory.

## Extract location

Extract the ZIP into:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT`

The package folder must be:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT\BD03_Package14_Expanded_JOB_Operator_Cost_Telemetry`

Do not extract it inside `results`.

## Run from Windows CMD

```cmd
powershell -NoProfile -Command "Expand-Archive -LiteralPath '%USERPROFILE%\Downloads\BD03_Package14_Expanded_JOB_Operator_Cost_Telemetry.zip' -DestinationPath 'D:\SEM6\BIG DATA ANALYTICS\PROJECT' -Force"
"%SystemRoot%\System32\wsl.exe" -d Ubuntu-22.04
```

## Run from WSL

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package14_Expanded_JOB_Operator_Cost_Telemetry/run_package14.sh
```

The launcher runs six dependency-free unit tests, compiles the Python modules, locates `spark-submit`, and runs Spark with `local[4]` and a 2 GB driver. No pip installation is required.

## Outputs

A timestamped result directory is created under:

`results/job_cost_telemetry_v1/run_<UTC timestamp>/`

- `cohort_profile.csv`, `cohort_summary.csv`
- `workload_features.csv`
- `multiway_benchmark_runs.csv` — includes unique `job_group_id` for each action
- `multiway_benchmark_summary.csv`
- `multiway_correctness_validation.csv`
- `physical_plans/` — one physical plan per workload/strategy
- `event_metrics_by_action.csv` — one event-metric row per warmup/measured action
- `event_metrics_mapping_audit.csv` — job/stage/task mapping counters by action
- `strategy_cost_component_profiles.csv` — medians of post-execution metrics over the five measured actions
- `event_metrics_validation.csv`
- `package14_summary.json`, `package14_report.txt`

The event log is stored separately under:

`logs/spark-events-local/job_cost_telemetry_v1/run_<UTC timestamp>/`

## Interpretation limits

1. `executor_cpu_time_ms`, shuffle, spill, GC and peak memory are observed after execution. They are useful for explaining measured cost, not as pre-execution predictor features.
2. Broadcast replication payload bytes are not inferred from a BroadcastHashJoin plan. If a trustworthy serialized broadcast-size metric is unavailable, it remains unmeasured.
3. `task_max_to_median_run_time_ratio` is a task executor-run-time imbalance diagnostic. It is not automatically identical to any separate evaluator metric definition.
4. Data is a bounded single-node JOB sample. It is not full JOB-scale or multi-node evidence.
5. SALTED is a PySpark SQL prototype. It is not the paper's BPAG algorithm or a Spark Catalyst/JVM implementation.
6. Job-group properties are cleared with the supported `SparkContext.setLocalProperty(key, None)` API after each action; Spark 3.5 PySpark does not provide `clearJobGroup()`.

A `PARTIAL_PACKAGE14_EVENT_MAPPING_REVIEW_REQUIRED` status means inspect mapping audit rows; do not treat missing metrics as zero.
7. A PASS establishes complete job-group/task mapping and benchmark correctness for this campaign, not cost-model accuracy, selector accuracy, BPAG fidelity or overall project completion.

## After Package 14

Use measured cost profiles for descriptive cost decomposition and ablation planning. Keep pre-execution features and post-execution diagnostics separate. The next engineering step is to improve the per-key selector on pre-execution features and separately complete BPAG-R strategy coverage and Catalyst/JVM integration.
