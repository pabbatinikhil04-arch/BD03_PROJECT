# BD-03 Package 4 — BPAG-R Granularity Validation

## Purpose

Package 3 demonstrated a Spark 3.5.7 PySpark RDD-level BPAG-R prototype, but its sample run surfaced a GCD=1 case where raw Equation 11 produced 15,012 partitions for 36 cores. Package 4 adds a deterministic, bounded GCD reconstruction policy and tests it over four Zipf workloads (`s = 0.5, 1.0, 1.5, 2.0`).

It compares Spark's default `partitionBy(36)` against a BPAG-R-inspired sampled key partition map using the adjusted partition count. Each dataset/strategy uses one warm-up and five measured runs, with exact per-key count validation.

## Important fidelity statement

The paper states that when `gcd(Vmax, Ap)` is too small, `Vmax` and `Ap` should be adjusted toward composite values and the GCD should meet a threshold. It does not fully specify a deterministic bounded search procedure. This package therefore implements an explicit reconstruction policy: search divisors of the sample count that produce 3x–4x the executor-core count (the interval reported in the paper's experimental discussion), move `Vmax` and `Ap` to nearby multiples, and choose the smallest relative adjustment. Outputs label this as a reconstruction policy, not verbatim original source code.

The HWKP/LWKP logic is also an explicit deterministic interpretation: top-frequency sampled keys are greedily assigned to the least-loaded partitions; other keys start from stable MurmurHash3 and use deterministic probing when the estimated partition load exceeds the configured tolerance.

This is still a **PySpark RDD-level prototype**, not a JVM `Partitioner` patch, Spark SQL physical-planner extension, or Catalyst optimizer rule. It does not claim complete reproduction of the paper's Spark 2.4.8 cluster experiments or Figure 8 dataset.

## Requirements

- Run from the project's WSL Ubuntu 22.04 environment.
- Python 3.10+.
- Spark 3.5.7 and Java 17.
- Package 3 completed results must exist under `results/bpag_r_fidelity_audit_v1/`.

## Install / extract

Extract this ZIP directly into:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT`

Expected package path:

`PROJECT/BD03_Package4_BPAGR_Granularity_Validation_FIXED`

## Run

In WSL:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package4_BPAGR_Granularity_Validation_FIXED/run_package4.sh
```

The launcher automatically runs six Python unit tests and then submits the Spark benchmark. The Spark event log directory is created within the active project root and converted to a URI using `Path.resolve().as_uri()`, following the working implementation used in Package 2.

## Output

A timestamped run folder is created at:

`results/bpag_r_granularity_validation_v1/run_YYYYMMDD_HHMMSS/`

Key outputs:

- `package4_summary.json`
- `granularity_adjustment.csv`
- `benchmark_runs.csv`
- `benchmark_summary.csv`
- `key_partition_map.csv`
- `package3_reference.json`
- `README_RESULTS.md`

## After execution

```bash
LATEST="$(find results/bpag_r_granularity_validation_v1 -maxdepth 1 -type d -name 'run_*' | sort | tail -1)"
cat "$LATEST/package4_summary.json"
cat "$LATEST/granularity_adjustment.csv"
cat "$LATEST/benchmark_summary.csv"
```

Do not interpret one local WSL machine as a multi-node cluster result. Keep this experiment separate from the required Spark SQL/Catalyst integration work.
