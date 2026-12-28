# BD-03 Sampled Heavy-Key Strategy Benchmark

This package benchmarks sampled heavy-key candidate lists with Spark 3.5.7.

## Protocol
- 15% sample, fixed seed 42.
- Three datasets: `zipf-1.0`, `zipf-1.5`, `zipf-2.0`.
- Four comparable strategy implementations, one warm-up and five measured runs per candidate/strategy.
- Uses sampled `estimated_frequency` for candidate selection and sampled split-count planning.
- Exact frequency is validation-only and never used to choose sampled candidates or split counts.

## Important scope note
This is an isolated-key join and aggregation microbenchmark. Filtering/caching is excluded from the measured interval. It must not be described as full-query or multiway-join validation.

## Extract location
Extract the ZIP directly into:
`D:\SEM6\BIG DATA ANALYTICS\PROJECT`

It creates:
`BD03_Sampled_Key_Strategy_Benchmark`

## Run in Windows CMD
```cmd
cd /d "D:\SEM6\BIG DATA ANALYTICS\PROJECT"
BD03_Sampled_Key_Strategy_Benchmark\run_sampled_benchmark.cmd
```

## Run directly in WSL
```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Sampled_Key_Strategy_Benchmark/run_sampled_benchmark.sh
```

## Inputs
- `results/oracle_sampled_v1/sampled_candidate_lists/15pct/zipf-1.0_15pct_seed42_benchmark_keys.csv`
- Same pattern for `zipf-1.5` and `zipf-2.0`.
- Existing Parquet inputs under `data/dataset`.

## Outputs
`results/sampled_key_benchmark_v1/15pct_seed42/`

- `sampled_key_benchmark_runs.csv`
- `sampled_key_benchmark_validation.csv`
- `sampled_key_benchmark_summary.csv`
- `sampled_key_exhaustive_best.csv`
- `sampled_key_physical_plan_audit.csv`
- `sampled_key_oracle_coverage.csv`
- `sampled_key_benchmark_manifest.json`
- `sampled_key_benchmark_report.txt`
- `physical_plans/`

Event logs:
`logs/spark-events-local/sampled_key_benchmark_v1/15pct_seed42/`

The script refuses to overwrite a non-empty output directory.
