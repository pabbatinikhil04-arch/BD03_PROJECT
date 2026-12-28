# Package 22 method and evidence boundary

1. Validate the Package 14 PASS marker, 18 unique workloads, 90 strategy medians, 90 correctness rows, 90 telemetry profiles, 540 event-action mappings, and five telemetry validation checks.
2. Derive the same seven pre-execution workload predictors used in Package 15. The runtime median remains the supervised target. Event-log task counters are excluded.
3. For each of LOW, MID and HIGH expansion, hold that entire cohort out. Fit five ridge models on the other 12 workload instances; apply them to the six held-out workload instances. No held-out workload row participates in scaling or coefficient estimation.
4. Select the strategy with the smallest predicted median runtime. Compare against a strategy selected using training-cohort mean runtime only.
5. Report MAPE and Spearman per strategy and selector exact winner, within-10%-regret rate, mean regret and maximum regret. Apply gates separately and preserve NOT_EVALUATED states for per-key and BPAG-R SQL outcomes.

The final model bundle is trained on all 18 rows only after grouped evaluation has completed. It is an artifact for a workload-level demo, not the source of cross-validation metrics.
