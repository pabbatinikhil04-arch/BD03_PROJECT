# BD-03 Oracle vs Sampled Strategy Comparison v1

## Purpose
Offline comparison of the completed Oracle and 15%-sampled heavy-key strategy benchmark outputs. This package does **not** start Spark, rerun experiments, or modify existing result files.

It compares the three identically named strategies (No Change, Broadcast, Salting) on the same 26 keys. It reports the exact-frequency split and sampled-estimate split separately because they use different frequency inputs and are not the same implementation.

## Required project layout
Extract this folder directly under:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT`

Expected package path:

`PROJECT/BD03_Oracle_Sampled_Strategy_Comparison/`

Required existing results:

- `results/per_key_group_benchmark_v1/per_key_group_strategy_summary.csv`
- `results/per_key_group_benchmark_v1/per_key_group_exhaustive_best.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_runs.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_validation.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_summary.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_exhaustive_best.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_oracle_coverage.csv`

## Run from Windows CMD

```cmd
cd /d "D:\SEM6\BIG DATA ANALYTICS\PROJECT"
BD03_Oracle_Sampled_Strategy_Comparison\run_comparison.cmd
```

The CMD launcher calls WSL using `%SystemRoot%\System32\wsl.exe`; it does not depend on `wsl.exe` being in the CMD PATH.

## Run directly in WSL

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Oracle_Sampled_Strategy_Comparison/run_comparison.sh
```

Requirements: Python 3.10+ standard library only. No pip installation, NumPy, PySpark, or Spark runtime is needed for this offline analysis.

## Outputs
A timestamped folder is created under:

`results/oracle_sampled_strategy_comparison_v1/run_<UTC timestamp>/`

Files:

- `per_key_strategy_timing_comparison.csv`
- `per_key_winner_comparison.csv`
- `sample_frequency_estimation_error.csv`
- `oracle_coverage_summary.csv`
- `comparison_summary_metrics.csv`
- `oracle_sampled_comparison_report.txt`
- `comparison_manifest.json`

## Interpretation constraints

1. Oracle and sampled campaigns are separate runs; timing deltas are descriptive, not causal speedup claims.
2. Only No Change, Broadcast, and Salting are common named implementations and compared as such.
3. Oracle `EXACT_FREQ_SPLIT_AGG` and sampled `SAMPLED_ESTIMATE_SPLIT_AGG` remain separate split variants. Do not report them as identical strategies.
4. The dataset is three Zipf distributions and the workload is an isolated-key microbenchmark. This does not prove generalization to full queries or JOB multiway joins.
5. Common-three winner agreement is descriptive and is not the held-out selector accuracy target.
6. Exact frequency is used only in post-selection validation/error analysis, never to select sampled keys.
