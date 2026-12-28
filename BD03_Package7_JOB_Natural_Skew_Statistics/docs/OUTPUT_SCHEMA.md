# Package 7 output schema

- `job_natural_skew_profile.csv`: full-table row/distinct-key counts, frequency quantiles, and top-20 natural heavy keys for each JOB aggregation column.
- `heavy_key_detection.csv`: sampled versus exact Oracle top-key precision, recall and F1.
- `strategy_runs.csv`: warm-up/measured per-run aggregation runtime, result-group count, total count, checksum sum, min/max group count, selected heavy-key count.
- `strategy_summary.csv`: median runtime, Q1-Q3 spread, and runtime delta versus Spark default.
- `correctness_validation.csv`: bidirectional `EXCEPT ALL` mismatch counts and checksum match per salted method/table.
- `statistical_tests.csv`: paired exact Wilcoxon signed-rank p-values and Holm-adjusted values for each table and salted strategy versus default.
- `package7_summary.json`: environment, benchmark design, correctness status and interpretation scope.
