# Paper-to-code mapping used by Package 20

Source paper: Li et al., *A Real-Time Partition Generation Mechanism for Data Skew Mitigation in Spark Computing Environment*, Journal of Grid Computing 21:62 (2023), DOI 10.1007/s10723-023-09700-y.

- Algorithm 1: optimized step-size sampling. The current adapter reproduces the sampling idea but executes over collected partition key sequences in Python rather than on map-side executors.
- Algorithm 2: sampled frequencies are aggregated and scaled by the configured sampling ratio.
- Equations 9-11: average key-value load per core, GCD granularity and partition count. The current code rounds the per-core estimate and uses a simplified phi adjustment; retain as a documented deviation.
- Algorithm 3: high-weight keys are mapped to a split with the greatest remaining capacity. Paper prose says the split is marked unavailable when a threshold is reached, but the inequality around remaining vs used weight is ambiguous; current implementation uses a remaining-capacity reserve interpretation.
- Algorithm 4: low-weight keys first use MurmurHash. A collision is resolved via the pseudo-random offset sequence and stored in Tc. The current implementation restarts its shuffled probe list for every key, then uses a least-loaded fallback; this is a practical adaptation, not literal equivalence.
- Algorithm 5: the routing method is used during shuffle/getPartition. The existing project code has not been integrated as a custom Spark SQL/Catalyst shuffle partitioner.

The package must preserve this distinction in all written claims.
