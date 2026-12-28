# Output interpretation

| Output | Meaning |
|---|---|
| `oracle_measured_runs_with_event_metrics.csv` | 520 measured Oracle rows joined to the Spark event metrics using exact Spark job group IDs. |
| `oracle_cost_component_profiles.csv` | 104 key/strategy profiles; medians across five measured runs. |
| `observed_component_runtime_associations.csv` | Pearson and Spearman associations between observed components and log runtime. These are descriptive, not causal. |
| `observed_component_ablation_lodo.csv` | Held-out-dataset predictions for the explanatory post-execution component models. |
| `observed_component_ablation_summary.csv` | LODO MAPE and Spearman for the component-removal variants. |
| `oracle_sampled_common_strategy_timing.csv` | Descriptive per-key comparison for No Change, Broadcast and Salting; split methods are kept separate. |
| `cost_term_ablation_report.txt` | Human-readable checks, interpretation and limitations. |
| `cost_term_ablation_manifest.json` | Machine-readable inputs, counts and status. |

## Important distinction

These component ablations are based on measurements taken after execution. They answer an explanatory question about observed execution cost, not the pre-execution decision problem. For pre-execution selection, use only features available before execution. A separate, validated replication-size estimate is required before claiming a replication-term ablation.
