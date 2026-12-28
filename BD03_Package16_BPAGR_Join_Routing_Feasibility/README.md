# BD-03 Package 16 — BPAG-R Join-Key Routing Feasibility Audit

## Purpose

Package 16 addresses a major evidence gap: prior JOB multiway comparisons did not include a BPAG-R strategy. This package applies the existing audited BPAG-R key-to-partition planner to per-movie join-work estimates derived from the exact Package 14 cohort inputs.

It compares four routing policies for each of the six query templates in each of the three expansion cohorts:

- `MURMUR3_HASH_BASELINE`
- `BPAGR_ORACLE_ESTIMATE` (exact per-movie join-work counts; diagnostic upper bound)
- `BPAGR_SAMPLED_03PCT`
- `BPAGR_SAMPLED_15PCT`

The sampling uses BPAG-R Algorithm 1 `step_size_sample` separately on each table's observed Spark RDD partitions. Algorithm 2 scales sampled counts by the configured sample rate. Estimated multiway join work is then the product of the estimated row counts across the tables participating in that query.

## Important scope and honesty notes

This is a **partition-load feasibility audit**, not a SQL join runtime benchmark. It does not claim any runtime speedup, and does not execute the SQL joins. It evaluates how the existing key-to-partition plan distributes estimated join-work over 36 fixed partitions. The BPAG-R core is the currently audited implementation containing weighted high-/low-key assignment and deterministic MurmurHash3 collision probing; this package does not claim a complete reproduction of the paper.

Each `movie_id` is assigned to exactly one partition by this adapter. A single dominant movie key therefore cannot be split across multiple partitions. The output includes `max_single_key_fraction` and `single_key_lower_bound_max_to_mean` to make this hard limit visible. Equation 11's recommended partition count is logged as a diagnostic, while all compared policies retain 36 partitions to isolate assignment quality.

Sampled policies use MurmurHash3 fallback for keys absent from the sampled plan. The 3% and 15% sampling coverage and estimated mass error are reported separately.

## Inputs

- Latest Package 14 run under `results/job_cost_telemetry_v1/run_*/cohort_profile.csv`
- JOB Parquet directories under `data/dataset/job-imdb/parquet_named/`
- Spark 3.5.x, Python 3.10, Java 17 as used by the BD-03 environment

## Run

From the project root in WSL:

```bash
bash BD03_Package16_BPAGR_Join_Routing_Feasibility/run_package16.sh
```

Optional explicit Package 14 input:

```bash
BD03_PACKAGE16_INPUT_RUN="/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT/results/job_cost_telemetry_v1/run_20261226_050619" \
bash BD03_Package16_BPAGR_Join_Routing_Feasibility/run_package16.sh
```

## Outputs

`results/bpag_r_join_routing_v1/run_TIMESTAMP/`

- `sampling_diagnostics.csv`
- `workload_partition_load_summary.csv`
- `key_partition_assignments.csv`
- `partition_loads.csv`
- `hash_vs_bpag_comparison.csv`
- `eq11_partition_count_audit.csv`
- `package16_summary.json`
- `package16_report.txt`

## Interpretation

A lower max-to-mean load ratio or partition-load coefficient of variation indicates more balanced estimated join work under the single-key routing assumption. It is not evidence of lower wall-clock runtime. The results should determine whether it is worthwhile to proceed to an end-to-end Spark RDD join adapter benchmark, or whether the one-partition-per-key limitation makes this particular adapter unsuitable for highly skewed join keys.
