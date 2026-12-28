# BD-03 Package 9 — JOB Shared Heavy-Key Join Benchmark

## Purpose

Package 8 found no movie_id that was simultaneously above the strict p99 frequency cutoff on both sides of any audited pair. Package 9 performs a transparent **top-rank overlap sensitivity audit** at 1%, 2%, and 5% of distinct movie IDs on each side. It then benchmarks a bounded two-way JOB join only when it finds a shared rank-heavy key whose estimated per-key join product is within the configured cap.

This is a real JOB movie_id join experiment. It does not relabel the Package 8 p99 result, and it never materializes an unbounded raw join.

## Strategies

1. `SPARK_DEFAULT_JOIN`: ordinary equality join, with a final aggregate over the joined rows.
2. `SALTED_HEAVY_KEY_JOIN_8`: assigns each left row to one salt and replicates the right-side rows across eight salt values. This preserves every pair in the many-to-many equality join while distributing a shared heavy key across salt buckets.

The Oracle heavy-key identity is used only to choose the bounded benchmark key. This is a controlled diagnostic benchmark, not the learned selector and not proof that the sampled detector can identify the key in deployment.

## Requirements

- Existing project root: `D:\SEM6\BIG DATA ANALYTICS\PROJECT`
- JOB Parquet directories under `data/dataset/job-imdb/parquet_named/`
- Spark 3.5.x and Python 3.10+
- No additional Python packages required

## Run

From WSL Ubuntu:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package9_JOB_Shared_Heavy_Key_Join_Benchmark/run_package9.sh
```

## Outputs

A timestamped directory is created under:

`results/job_shared_heavy_key_join_v1/run_YYYYMMDD_HHMMSS/`

Key files:

- `package9_summary.json`
- `rank_overlap_sensitivity.csv`
- `pairwise_heavy_key_candidates.csv`
- `benchmark_runs.csv`
- `benchmark_summary.csv`
- `correctness_validation.csv`
- `physical_plans/`

Spark event logs are placed under the active project root:

`logs/spark-events-local/job_shared_heavy_key_join_v1/`

## Safety and interpretation

- Default per-key estimated join-row cap: 1,000,000.
- Candidate overlap is checked at top-1%, top-2%, and top-5% **rank among distinct keys**, not the numeric p99 frequency cutoff used by Package 8.
- Only the selected movie_id is filtered on each side before the join benchmark.
- Expected join rows are computed as `left_frequency * right_frequency` before execution and checked against the cap.
- If no bounded shared candidate exists even at 5%, the package writes a diagnostic summary and exits without executing a join. It does not invent a natural heavy key.
- The output is a two-way, single-key JOB workload. It does not by itself satisfy the complete three-/four-way JOB chain, Catalyst integration, or multi-node requirement.
