# Package 11 scope and decision record

Package 10 is a valid bounded JOB multiway join-plus-group-by benchmark: 3 workloads × 5 strategies, one warmup and five measured runs, 15 strategy correctness validations, and zero reported mismatches. It provides empirical labels for a small audit dataset.

The sample contains only three workload classes. A predictive model trained and tested on these same three rows would be highly prone to leakage and would not establish generalization. Package 11 therefore produces labels and retrospective fixed-policy regret only. A later calibration package must add independent workload instances and operator-level features before conducting grouped/nested validation.

Package 10's timing evidence, as currently reported:
- `3WAY_INFO_TYPE`: AQE has the lowest median (0.1871 s).
- `4WAY_KEYWORD`: DEFAULT has the lowest median (0.1852 s).
- `4WAY_COMPANY`: DEFAULT has the lowest median (0.1792 s).

Across these three bounded workloads, DEFAULT is the empirical winner on two; AQE on one. This is a descriptive result, not a statistically significant claim.
