# BD-03 Package 6 — Nested LODO Selector Validation

This package consumes the existing Package 1 pre-execution feature tables and Package 5 aggregation benchmark summary. It does **not** launch Spark or rewrite prior results.

## Why this package follows Package 5

Package 5 passed all exact-result checks, but its two-stage salting extension was slower than Spark default on all four tested 100k-row Zipf aggregation workloads. It reduced the first-shuffle max/median ratio clearly only for Zipf-2.0; Zipf-1.5 improvement was slight, while Zipf-0.5/1.0 ratios worsened. This is evidence that strategy choice should be selective and that aggregation evidence must not be silently treated as join evidence.

## What Package 6 does

1. Reads `oracle_preexecution_cost_features.csv` and `sampled_preexecution_cost_features.csv` from the latest `results/package1_cost_model_completion_v1/run_*`.
2. Uses a dataset-held-out outer LODO evaluation.
3. Tunes Ridge alpha using inner LODO folds drawn only from the outer-training datasets.
4. Reports per-key selector accuracy/regret and per-query selector decisions.
5. Compares against fixed and training-global strategy policies.
6. Audits Package 5's aggregation salting runtime/imbalance trade-off separately.
7. Checks that execution outcomes are not used as model features.

## Important limits

- Only three synthetic Zipf datasets underpin the per-key selector validation.
- Nested LODO does not make this independent external validation; the sample is still small.
- Package 5 is a separate aggregation workload. Its timings are not transferred as labels into the join-plus-aggregation model.
- The result is an evaluation of a Ridge selection pipeline, not the required Spark Catalyst rule.
- A PASS means the analysis ran and inputs passed validation; it does not mean that evaluator thresholds were achieved. Check `evaluator_target_status.csv`.

## Required inputs

- `results/package1_cost_model_completion_v1/run_*/oracle_preexecution_cost_features.csv`
- `results/package1_cost_model_completion_v1/run_*/sampled_preexecution_cost_features.csv`
- `results/skew_aware_aggregation_v1/run_*/strategy_summary.csv`

Package 1 and Package 5 must already have completed successfully.

## Run from WSL

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package6_Nested_LODO_Selector_Validation/run_package6.sh
```

## Outputs

`results/package6_nested_lodo_selector_v1/run_YYYYMMDD_HHMMSS/` contains:

- `package6_summary.json`, `package6_report.txt`
- `nested_lodo_predictions.csv`
- `nested_lodo_key_decisions.csv`
- `nested_lodo_query_decisions.csv`
- `nested_lodo_alpha_tuning_trace.csv`
- `nested_lodo_metrics.csv`
- `heldout_policy_baselines.csv`
- `package5_aggregation_salt_calibration.csv`
- `feature_leakage_audit.csv`
- `evaluator_target_status.csv`

No existing result files are deleted or overwritten.
