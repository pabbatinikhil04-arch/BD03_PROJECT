# BD-03 Oracle vs Sampled Heavy-Key Analysis

## Purpose
Compare sampled heavy-key candidates (3% and 15%, across available seeds) with the exact Oracle heavy-key set using the same declared `>1% of input rows` threshold. Generate benchmark-compatible candidate lists for a later sampled-key strategy benchmark.

## Important leakage control
- Candidate selection uses only `estimated_frequency / input_rows > 0.01`.
- Exact counts are joined only after the sample has selected a key, for overlap evaluation and later benchmark input validation.
- `exact_frequency` in generated candidate lists is explicitly for benchmark correctness validation only. Do not use it as a selector feature or as the sampled estimate.

## Install location
Extract the ZIP directly into:
`D:\SEM6\BIG DATA ANALYTICS\PROJECT`

The package folder must be:
`D:\SEM6\BIG DATA ANALYTICS\PROJECT\BD03_Oracle_Sampled_HeavyKey_Analysis`

## Run from Windows CMD
```cmd
cd /d "D:\SEM6\BIG DATA ANALYTICS\PROJECT"
BD03_Oracle_Sampled_HeavyKey_Analysis\run_analysis.cmd
```

## Run from WSL
```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Oracle_Sampled_HeavyKey_Analysis/run_analysis.sh
```

## Inputs expected
- `results/cost_model_v1/oracle_heavy_key_groups_gt1pct.csv`
- `results/skew_statistics.csv`
- `results/exact_key_counts/<dataset>/*.csv`
- `results/bpag_r/sampling_accuracy/estimates_<dataset>_{3,15}pct_seed*.csv`

Datasets: zipf-1.0, zipf-1.5, zipf-2.0.

## Outputs
Created under `results/oracle_sampled_v1/`:
- `oracle_vs_sampled_seed_comparison.csv`
- `oracle_vs_sampled_pooled_summary.csv`
- `sampled_candidate_keys_all_seeds.csv`
- `sampled_candidate_lists/3pct/` and `sampled_candidate_lists/15pct/`
- `oracle_vs_sampled_report.txt`

This package does not start Spark, rerun benchmarks, or overwrite previous results. After this analysis, decide a sampled-key benchmark protocol and run the existing strategy harness on those candidate lists.
