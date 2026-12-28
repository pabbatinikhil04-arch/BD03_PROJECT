# Package 4 — BPAG-R Granularity Validation

Status: **PASS**
Spark: 3.5.7
Correctness: 8 validations, 0 failures.
Datasets: zipf-0.5, zipf-1.0, zipf-1.5, zipf-2.0.

The adjusted partition-count calculation is an explicit, deterministic reconstruction policy. It is not presented as a verbatim reproduction of an algorithm the paper does not specify in full.
The experiment is a PySpark RDD key-partitioning prototype. It does not implement a JVM Spark Partitioner patch, Spark SQL physical-planner extension, or Catalyst rule.

## Output files
- `granularity_adjustment.csv` — raw and adjusted Equation 11 values.
- `benchmark_runs.csv` — warm-up and measured run records.
- `benchmark_summary.csv` — per-dataset strategy medians.
- `key_partition_map.csv` — sampled plan with exact-frequency validation-only column.
- `package3_reference.json` — Package 3 run/status linked to this experiment.
