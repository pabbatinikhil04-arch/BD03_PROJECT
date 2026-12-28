# BD-03 Per-Key Cost Model and Selector v1

A single-run package for the next BD-03 project stage. It combines the existing benchmark summaries, Oracle heavy-key list, skew statistics and validated Spark event metrics; builds a leakage-safe per-key cost dataset; performs leave-one-dataset-out evaluation; and reports selector accuracy/regret against exhaustive best measured strategies.

**It does not rerun Spark or the 520 benchmark measurements.**

## Required placement

Extract this folder directly into:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT`

Expected location:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT\BD03_Per_Key_Cost_Model_Selector`

Do not extract it inside `results`.

## Run from Windows CMD

```cmd
cd /d "D:\SEM6\BIG DATA ANALYTICS\PROJECT"
BD03_Per_Key_Cost_Model_Selector\run_cost_model.cmd
```

## Run from WSL

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Per_Key_Cost_Model_Selector/run_cost_model.sh
```

## Dependency

Python 3 and NumPy are required. The previous BD-03 cost-model stage already used NumPy. If NumPy is missing in WSL:

```bash
python3 -m pip install --user numpy
```

## Required existing inputs

- `results/per_key_group_benchmark_v1/per_key_group_strategy_summary.csv`
- `results/per_key_group_benchmark_v1/per_key_group_validation.csv`
- `results/per_key_group_benchmark_v1/per_key_group_exhaustive_best.csv`
- `results/per_key_group_benchmark_v1/event_extraction_v1/per_key_group_event_metrics.csv`
- `results/per_key_group_benchmark_v1/event_extraction_v1/event_metrics_manifest.json`
- `results/cost_model_v1/oracle_heavy_key_groups_gt1pct.csv`
- `results/skew_statistics.csv`

The script checks input counts and validation status before generating outputs.

## Generated outputs

All files are created under `results/per_key_cost_model_v1/`:

- `per_key_group_cost_training_data.csv`
- `cost_model_lodo_predictions.csv`
- `selector_lodo_decisions.csv`
- `cost_model_selector_metrics.csv`
- `preexecution_feature_ablation_lodo.csv`
- `observed_cost_component_profile.csv`
- `full_fit_selector_predictions.csv`
- `cost_model_coefficients.csv`
- `cost_model_selector_report.txt`
- `cost_model_manifest.json`

## Important interpretation

The model predicts median time for an isolated heavy-key join+aggregation microbenchmark. It uses only pre-execution fields as predictors. Event metrics are post-execution diagnostics and are not used as predictors. The current dataset coverage is only three Zipf distributions and 26 Oracle keys. Read the generated report before claiming evaluator targets are achieved.
