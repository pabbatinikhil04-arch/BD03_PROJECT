# Output guide

- `per_key_strategy_timing_comparison.csv`: per-key median Oracle and sampled timings for the three shared strategies, plus a clearly marked non-equivalent split-variant row.
- `per_key_winner_comparison.csv`: Oracle and sampled exhaustive winners, common-three strategy agreement, and regret when applying the sampled common-three winner to Oracle medians.
- `sample_frequency_estimation_error.csv`: estimated frequency compared with exact validation-only frequency after candidate selection.
- `oracle_coverage_summary.csv`: precision, recall and F1 copied from the sampled benchmark's fixed-seed coverage results.
- `comparison_summary_metrics.csv`: aggregate descriptive metrics.
- `oracle_sampled_comparison_report.txt`: human-readable findings and limitations.
- `comparison_manifest.json`: machine-readable run metadata and status.
