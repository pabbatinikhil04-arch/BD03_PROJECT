# Design notes

- The first measured policy for a workload is not special for correctness: all strategies are compared by stable per-movie aggregate count signature.
- AQE settings are set before constructing each query so the query captures the intended settings.
- `executedPlan().toString()` is collected after the action to observe the final adaptive plan where Spark exposes it.
- Plan markers are string-derived and are descriptive, not a substitute for structured Spark SQL metric extraction.
- Runtime medians are descriptive for this bounded local workload. This package does not perform hypothesis testing.
