# BD-03 Package 22 — Leakage-Safe Cost Model and Selector Evaluation

Package 22 re-evaluates a workload-level strategy selector against Package 14's measured Spark SQL runtime campaign. It does not rerun Spark: it validates Package 14's source artifacts, performs grouped holdout modelling, writes a fitted model bundle, and produces a CLI prediction example.

## Method

- Source labels: Package 14 `multiway_benchmark_summary.csv` medians (90 rows: 18 JOB workloads × five measured strategies).
- Source features: Package 14 `workload_features.csv` (seven derived pre-execution predictors).
- Model: one ridge regression per strategy, predicting log median runtime, fixed ridge lambda 1.0.
- Validation: leave-one-expansion-cohort-out (three folds); each fold trains on the other two cohorts. Standardization and regression coefficients are fit using training-fold rows only.
- Comparator: train-only global policy (the strategy with the lowest training mean runtime) and per-strategy training-median runtime predictor.
- Post-execution Spark event telemetry is only audited and never used as a feature.
- Gate file explicitly reports whether the measured evidence meets MAPE, Spearman, selector accuracy and regret targets. Per-key and BPAG-R SQL labels are marked not evaluated, not passed.

## Inputs

Latest `results/job_cost_telemetry_v1/run_*` is found automatically. Set `BD03_PACKAGE22_INPUT` to a specific Package 14 run to pin the source. Package 14 must have PASS status and all expected files.

## Run

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package22_LeakageSafe_Cost_Model_and_Selector/run_package22.sh
```

## Outputs

`results/package22_cost_model_selector_v1/run_<UTC timestamp>/`

- `loco_model_predictions.csv`
- `loco_selector_predictions.csv`
- `loco_fold_summary.csv`
- `cost_model_metrics_by_strategy.csv`
- `training_median_baseline_metrics.csv`
- `standardized_coefficients_by_fold.csv`
- `strategy_model_bundle.json`
- `example_workload_features.json`
- `evaluator_target_gate.csv`
- `postexecution_telemetry_exclusion_audit.csv`
- `package22_summary.json`, `package22_report.txt`

Apply the full-data model bundle to a workload feature JSON:

```bash
python3 BD03_Package22_LeakageSafe_Cost_Model_and_Selector/scripts/predict_strategy.py \
  --model "$LATEST/strategy_model_bundle.json" \
  --input "$LATEST/example_workload_features.json"
```

## Interpretation and limitations

This is a workload-level proof-of-concept using 18 related JOB workload instances and three expansion cohorts. The held-out folds are small and correlated; the results do not establish per-key generalization or the BD-03 per-key evaluator criteria. Package 14 strategy labels are DEFAULT, AQE, BROADCAST, REPARTITION, SALTED; SALTED is not BPAG-R. Package 21's synthetic per-key join-pair allocation replay is deliberately not treated as measured SQL runtime. No Catalyst/JVM custom partitioner, BPAG-R SQL runtime, or multi-node evidence is added here.
