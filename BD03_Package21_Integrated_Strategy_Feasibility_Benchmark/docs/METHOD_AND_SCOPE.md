# Package 21 method and scope

## Why this package
Package 20 showed that single-key-per-partition routing cannot split the dominant
key under severe Zipf skew. Package 21 therefore compares the intended four-way
strategy portfolio using identical two-sided input frequencies and explicit
replication feasibility diagnostics.

## Definitions
For join key `k`, the exact expected output work is `J_k = L_k × R_k`, where `L_k`
and `R_k` are left and right input frequencies. Total logical output work is
`J = Σ_k J_k`. For a strategy with partition loads `P_i`, the balance indicators
are `max(P_i)/(J/P)` and the population coefficient of variation.

## Interpretation guardrails
The package measures logical join-pair work placement and replication estimates,
not end-to-end SQL execution time. Broadcast's task-side frequency-map lookup
is a real Spark broadcast action. The smaller frequency map is selected for
broadcast, pair-RDD records use Spark's required two-element key/value structure,
and probe-side chunks are idealized. Broadcast size limits are estimates based
on frequency-map entries, not Spark SQL's serialized relation size. Salting
and BPAG-R are work-allocation models rather than SQL operator rewrites. The
results are suitable for comparing feasibility and identifying the next SQL/JVM
integration requirements, not for claiming speedup.
