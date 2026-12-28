# BD-03 Package 5 — Skew-Aware Two-Stage Aggregation Validation

## Purpose

Package 4 showed that a one-partition-per-key routing map cannot split the records for a single hot key. Increasing the target partition count alone therefore did not remove hot-key concentration. Package 5 evaluates an aggregation-specific extension that salts selected heavy keys before the first shuffle and merges partial results by the original key afterward.

This is **not** the original BPAG algorithm. It is a separate two-stage aggregation extension inspired by the project's skew-mitigation goal. It is not a JVM Partitioner patch, a Spark SQL physical planner extension, or a Catalyst rule.

## Strategies

1. `SPARK_DEFAULT_REDUCEBYKEY`: local map-side combine by original key, one hash shuffle, final aggregation.
2. `SAMPLED_HEAVY_KEY_SALT_8`: select the top 1% of the configured key domain using a 15% sample; locally combine by `(key, salt)`; distribute the salted groups in the first shuffle; merge partial results by original key in a second aggregation.
3. `ORACLE_HEAVY_KEY_SALT_8_DIAGNOSTIC`: use exact full-scan frequencies to choose the top 1% as a diagnostic upper bound. Oracle selection is not used by the sampled strategy and is not a deployable pre-execution selector.

Salt is stable for a row ID using MurmurHash3 x86_32. The default has 8 salt buckets. The input is synthetic Zipf data with exponents 0.5, 1.0, 1.5, and 2.0.

## Execution contract

- Spark 3.5.x, tested by the user's environment on Spark 3.5.7 in prior packages.
- Python 3.10+.
- WSL project root: `/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT`.
- Spark runs in `local[4]`, with 36 logical partitions, 100,000 rows and 2,000 possible keys per dataset.
- One warm-up and five measured runs per strategy/dataset.
- Exact full-input key counts are used only for output validation and Oracle diagnostic selection. The sampled strategy selects heavy keys from sampled counts only.
- Zipf draws may not instantiate every key in the configured key domain. Correctness is checked against all keys actually present in the full input scan, not against an assumption that every possible key appears.

## What is measured

- End-to-end aggregation runtime for the implemented pipeline.
- First-shuffle input records per destination partition, after map-side local combining.
- Maximum-to-median-nonempty first-shuffle partition-load ratio and coefficient of variation.
- Number of salted heavy keys and number of partial groups.
- Exact result correctness against full-scan key counts.
- Sampled heavy-key precision, recall, and F1 against Oracle top keys.

The first-shuffle load metric is a count of map-side-combined groups entering that shuffle. It is **not** raw input-row task time, CPU time, or Spark scheduler task duration. Event logs are retained for later task-metric extraction.

## Run

From WSL:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package5_SkewAware_Aggregation_Validation/run_package5.sh
```

The launcher runs seven Python unit tests, then submits one Spark application. It writes results to a new timestamped folder under:

`results/skew_aware_aggregation_v1/run_YYYYMMDD_HHMMSS/`

Spark event logs are written under:

`logs/spark-events-local/skew_aware_aggregation_v1/<run_id>/`

## Main outputs

- `package5_summary.json`
- `package5_report.txt`
- `strategy_runs.csv`
- `strategy_summary.csv`
- `heavy_key_selection.csv`
- `heavy_key_detection_summary.csv`
- `first_shuffle_partition_loads.csv`
- `correctness_validation.csv`

## Interpretation guardrails

- Do not assume salting will improve runtime on every workload. It adds an additional aggregation stage and shuffle; the result is experimental.
- Do not call Oracle salting a deployable selector. It is a diagnostic upper bound.
- Do not combine this result with Package 4 and claim the original BPAG algorithm was fixed. Package 4 remains a valid negative result for its one-partition-per-key routing prototype.
- This package does not satisfy the project's Catalyst rule or multi-node requirements.
