# Package 12 Results Review (user-provided run `run_20261226_045106`)

## Execution and correctness

- Spark 3.5.7, Java 17.0.21.1, WSL2 local single-node run.
- 3 expansion cohorts, 8 disjoint movie IDs per cohort.
- 6 query templates × 3 cohorts = 18 workload instances.
- 5 strategies and 5 measured executions per strategy/workload = 90 strategy summaries.
- 90/90 correctness records passed; zero mismatched groups/checksums; zero invalid timer rows.
- One warmup and five measured runs per strategy/workload.
- Only grouped aggregates were collected for checksum/equality validation.

## Cohort expansion

| Cohort | Selected IDs | Estimated total 4-way rows | Maximum per-movie estimated 4-way rows |
|---|---:|---:|---:|
| LOW_EXPANSION | 8 | 1,151 | 336 |
| MID_EXPANSION | 8 | 9,822 | 2,928 |
| HIGH_EXPANSION | 8 | 1,220,245 | 988,344 |

The high cohort is close to the configured one-million per-movie cap. These are bounded hash-sampled cohorts, not the full JOB distribution.

## Empirical winner counts (from measured medians)

- AQE: 16 of 18 workload instances (88.9%).
- DEFAULT: 1 of 18 (5.6%).
- BROADCAST: 1 of 18 (5.6%).

AQE was within 10% of the per-workload best median on all 18 instances; mean regret was approximately 0.04% and maximum regret approximately 0.53%.

For all-workload fixed-policy descriptive comparison:

| Strategy | Exact wins | Within 10% | Mean regret |
|---|---:|---:|---:|
| AQE | 88.9% | 100% | 0.04% |
| DEFAULT | 5.6% | 33.3% | 13.57% |
| BROADCAST | 5.6% | 38.9% | 11.70% |
| SALTED | 0% | 5.6% | 17.03% |
| REPARTITION | 0% | 0% | 71.82% |

These are descriptive workload-level medians, not statistically independent samples and not per-key selector accuracy. Timing values are sub-second and susceptible to local execution/caching overhead. Do not present them as full-scale speedup results.

## Package 12 limitations

- Bounded single-node JOB workload matrix.
- No faithful BPAG-R timing row.
- SALTED is a PySpark prototype, not BPAG-R.
- No Catalyst/JVM integration or multi-node evidence.
- The cohort labels derive from deterministic sampling and estimated join expansion; they are not independently collected clusters.
