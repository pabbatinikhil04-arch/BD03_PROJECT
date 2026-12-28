# Output files

- `strategy_descriptive_summary.csv`: across-key medians and IQRs per campaign and strategy.
- `wilcoxon_paired_comparisons_holm.csv`: exact paired signed-rank tests and Holm-adjusted p-values.
- `friedman_nemenyi_results.csv`: pooled and per-dataset Friedman results, Kendall W, average ranks, Nemenyi comparisons.
- `common_three_winner_transfer.csv`: common-three winner agreement and descriptive Oracle-median regret per key.
- `split_method_separate_results.csv`: exact-frequency and sampled-estimate split results reported separately.
- `observed_cost_component_profiles.csv`: per-key/strategy medians of observed Spark CPU, shuffle, memory, spill, task, and imbalance metrics.
- `observed_component_runtime_associations.csv`: descriptive Spearman associations between observed event components and Oracle median runtime.
- `statistical_evaluation_report.txt`: human-readable summary and caveats.
- `statistical_evaluation_manifest.json`: machine-readable input counts and status.
