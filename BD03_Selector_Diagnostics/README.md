# BD-03 Selector Diagnostics v1

This package reads the existing cost-model outputs and diagnoses held-out selector errors. It does not run Spark, rerun benchmarks, or retrain the model.

## Extract to
`D:\SEM6\BIG DATA ANALYTICS\PROJECT`

The extracted folder should be:
`PROJECT\BD03_Selector_Diagnostics\`

## Run from Windows CMD
```cmd
cd /d "D:\SEM6\BIG DATA ANALYTICS\PROJECT"
BD03_Selector_Diagnostics\run_diagnostics.cmd
```

Or from WSL:
```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Selector_Diagnostics/run_diagnostics.sh
```

## Inputs expected
`results/per_key_cost_model_v1/selector_lodo_decisions.csv`
`results/per_key_cost_model_v1/cost_model_lodo_predictions.csv`
`results/per_key_cost_model_v1/preexecution_feature_ablation_lodo.csv`
`results/per_key_cost_model_v1/cost_model_selector_metrics.csv`
`results/per_key_cost_model_v1/per_key_group_cost_training_data.csv`

## Outputs
Created in `results/per_key_cost_model_v1/diagnostics_v1/`:
- `selector_incorrect_decisions.csv`
- `selector_fold_summary.csv`
- `selector_diagnostics_report.txt`

No source result files are overwritten.
