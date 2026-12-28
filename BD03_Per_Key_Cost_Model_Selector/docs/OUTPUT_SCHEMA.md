# Output schema guide

- `per_key_group_cost_training_data.csv`: one row per dataset/key/strategy; contains pre-execution predictor fields, median wall time target, and observed event-log diagnostic fields prefixed `observed_median_`.
- `cost_model_lodo_predictions.csv`: held-out-dataset prediction for each key and strategy.
- `selector_lodo_decisions.csv`: predicted choice versus exhaustive best, with regret per held-out key group.
- `cost_model_selector_metrics.csv`: MAPE, Spearman, selection accuracy and regret target checks.
- `preexecution_feature_ablation_lodo.csv`: feature-set ablation results. This is not the evaluator's required shuffle/replication/CPU/imbalance cost-term ablation.
- `observed_cost_component_profile.csv`: observed median shuffle/CPU/imbalance/spill/memory component summaries by strategy. Diagnostic outcomes only.
- `full_fit_selector_predictions.csv`: selector predictions from a model fit on all 26 groups; for a prototype only, not unbiased evaluation.
- `cost_model_coefficients.csv`: coefficients from the full-data fitted ridge model.
- `cost_model_selector_report.txt`: human-readable interpretation, limitations and metrics.
- `cost_model_manifest.json`: machine-readable run summary.
