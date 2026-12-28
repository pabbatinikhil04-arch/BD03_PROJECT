# Output files

- `sampled_key_benchmark_runs.csv`: raw warm-up and measured run records.
- `sampled_key_benchmark_validation.csv`: per-candidate correctness comparison.
- `sampled_key_benchmark_summary.csv`: median and quartile execution times by candidate and strategy.
- `sampled_key_exhaustive_best.csv`: fastest measured strategy per sampled candidate.
- `sampled_key_physical_plan_audit.csv`: broadcast physical-plan evidence.
- `sampled_key_oracle_coverage.csv`: precision/recall/F1 of the fixed sampled candidate list versus Oracle.
- `sampled_key_benchmark_manifest.json`: configuration, counts and protocol rules.
- `sampled_key_benchmark_report.txt`: readable final summary.

Every measured run must have zero correctness mismatches. The broadcast plan must contain `BroadcastHashJoin`. The split planner consumes the sampled estimated frequency, never the exact validation count.
