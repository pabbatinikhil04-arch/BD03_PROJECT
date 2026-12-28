# Output file guide

| File | Description |
|---|---|
| `input_audit.csv` | Presence and basic metadata for every required project input |
| `sampled_oracle_coverage_input.csv` | Validated 3-dataset sample coverage table |
| `oracle_preexecution_cost_features.csv` | Oracle pre-execution proxy feature table and target label |
| `sampled_preexecution_cost_features.csv` | Sampled estimate pre-execution feature table and target label |
| `oracle_lodo_predictions.csv` | Oracle held-out runtime predictions |
| `sampled_15pct_seed42_lodo_predictions.csv` | Sampled held-out runtime predictions |
| `oracle_selector_decisions.csv` | Oracle per-key selector decisions and regret |
| `sampled_15pct_seed42_selector_decisions.csv` | Sampled per-key selector decisions and regret |
| `oracle_model_metrics.csv` | Oracle LODO MAPE, Spearman, accuracy and regret |
| `sampled_15pct_seed42_model_metrics.csv` | Sampled LODO metrics |
| `preexecution_cost_term_ablation_lodo.csv` | Full model and one-term-removed LODO results |
| `oracle_observed_event_component_audit.csv` | Actual event-derived component diagnostics, not predictors |
| `broadcast_replication_size_estimates.csv` | Explicit Parquet-size based broadcast replication estimate |
| `oracle_sampled_common_three_transfer.csv` | Descriptive common-three winner transfer by key |
| `*_full_fit_coefficients.csv` | Coefficients from full-data prototype fit; not evaluation metrics |
| `package1_cost_model_completion_report.txt` | Human-readable final report and evaluator target checks |
| `package1_manifest.json` | Machine-readable run metadata |
