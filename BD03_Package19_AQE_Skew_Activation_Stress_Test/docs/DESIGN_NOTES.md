# Design notes

Package 18's final plans reported `has_skew_partition_reader = 0` across nine bounded JOB workloads. In Package 17, selective salting was slower than AQE in all nine pairwise workloads. This diagnostic isolates AQE's own skew handling with a two-sided hot key, forced shuffle join, and low diagnostic thresholds.

The right-side heavy key is intentionally less frequent than the left-side heavy key so the join's output cardinality remains manageable. The key is still heavy relative to other right-side keys. Expected output is computed as the product of left/right frequencies for each key.

The code captures the final adaptive physical plan after each Spark action and detects skew markers from plan text. The marker is a diagnostic string check; raw full plan text is retained for manual verification.
