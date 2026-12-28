# Package 4 Output Review — Preserve as a Negative Result

Package 4's Spark execution passed its correctness validations, but its performance results show that the adjusted one-partition-per-key routing prototype did not mitigate the tested skew.

| Dataset | Spark default median (s) | BPAG-R adjusted median (s) | BPAG-R max/median | Default max/median |
|---|---:|---:|---:|---:|
| Zipf 0.5 | 1.6816 | 3.6431 | 1.487 | 1.369 |
| Zipf 1.0 | 1.6577 | 3.8199 | 22.107 | 6.750 |
| Zipf 1.5 | 1.5435 | 3.3116 | 287.712 | 50.473 |
| Zipf 2.0 | 1.6865 | 3.4638 | 4057.333 | 298.755 |

The configured partition count increased from 36 to 120. However, the current routing map still assigns each key to a single partition. A hot key therefore remains concentrated in one reducer partition. The adjusted partition count does not split the records for that key.

Package 4 should be retained unchanged as evidence that the tested mapping alone is insufficient for hot-key aggregation. Package 5 tests a distinct two-stage salting extension: partial aggregates are keyed by `(key, salt)` and then merged by the original key. It must be reported as an aggregation-specific extension, not as exact BPAG reproduction.

Correctness in Package 4 passed (8 validations, zero mismatches); performance did not. Both facts belong in the report.
