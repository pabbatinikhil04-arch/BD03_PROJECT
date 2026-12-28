# BD-03 Package 15 — Leakage-Safe Cost Model Validation

## Purpose

Package 15 converts the completed Package 14 JOB campaign into a leakage-safe cost-model dataset and evaluates an interpretable pre-execution runtime model. It does not launch Spark. It reads the latest completed Package 14 result directory and validates that the action-to-event mapping and correctness evidence are complete before modelling.

## Model design

- Unit of analysis: one `workload × strategy` row (18 workloads × 5 strategies = 90 rows).
- Runtime label: Package 14 `median_runtime_seconds`.
- Predictors only: pre-execution workload statistics from `workload_features.csv`: log input rows, log estimated join rows, join arity, log output groups, log max/mean estimated join rows, and two grouping-key indicators (company_id is the reference category).
- Model: separate ridge regression for each strategy, trained on log runtime. Feature standardization and regression coefficients are fitted only on the training cohorts in each fold.
- Evaluation: leave-one-expansion-cohort-out (LOCO): train on two cohorts and test on the third. Three folds, six workload instances per fold.
- Post-execution Spark telemetry is written to a separate diagnostic dataset and is explicitly excluded from predictors.

## Important limitations

Only 18 related workload instances and three cohort folds are available. This is an engineering baseline and leakage audit, not proof of per-key selector accuracy, broad generalization, or evaluator targets. A true per-key cost model still needs substantially more independent join keys/workloads, the evaluator's exact target definitions, and a stronger external holdout.

Package 14 telemetry must be interpreted carefully. All action groups mapped in this campaign, but some counters can be zero or low-variation on small cached workloads; Package 15 reports constant/zero fields so they are not treated as meaningful predictors. Post-execution telemetry is diagnostic only, not available before strategy choice.

Package 15 does not add BPAG-R timing, Catalyst/JVM integration, or multi-node evidence.

## Run

Extract into `D:\SEM6\BIG DATA ANALYTICS\PROJECT`, then in WSL:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package15_LeakageSafe_Cost_Model_Validation/run_package15.sh
```

To use a specific Package 14 run:

```bash
BD03_PACKAGE15_INPUT="/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT/results/job_cost_telemetry_v1/run_20261226_050619" \
  bash BD03_Package15_LeakageSafe_Cost_Model_Validation/run_package15.sh
```

## Outputs

`results/package15_cost_model_validation_v1/run_<UTC timestamp>/`

- `cost_model_training_dataset.csv`
- `loco_cost_model_predictions.csv`
- `loco_selector_predictions.csv`
- `loco_fold_summary.csv`
- `model_error_by_strategy_and_fold.csv`
- `telemetry_diagnostic_dataset.csv`
- `telemetry_quality_audit.csv`
- `feature_leakage_audit.csv`
- `package15_summary.json`
- `package15_report.txt`

The launcher runs 9 dependency-free unit tests and Python compilation before processing the supplied Package 14 result. No pip install or Spark run is required.
