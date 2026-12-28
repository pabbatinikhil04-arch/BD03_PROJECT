# BD-03 Package 20 - BPAG-R Fidelity and Reproduction Audit

## Purpose

This package closes the BPAG implementation-fidelity evidence gap and runs a reproducible assignment/load comparison on four Zipf workloads. It compares MurmurHash3 key partitioning, exact/oracle BPAG-R planning, and sampled BPAG-R planning at 3% and 15%.

## Important scope

This is a **Spark RDD partition-assignment and partition-load audit**, not a SQL runtime benchmark. It does not claim end-to-end join speedup, Catalyst/JVM integration, or complete reproduction of the 2023 paper. The one-key-to-one-partition adapter does not divide a single hot key across partitions.

The package includes `algorithm_fidelity_audit.csv` findings in the run output. These distinguish the original paper's Algorithms 1-5 and Equations 9-11 from adaptations in the current Python implementation. In particular, Algorithm 1 is simulated over collected Spark partition sequences; Equation 9-11 includes rounding/phi adjustments; Algorithm 3 contains a capacity-threshold interpretation because the prose/inequality is ambiguous; Algorithm 4 uses a deterministic shuffled offset list and least-loaded fallback; Algorithm 5 is not a custom Spark SQL shuffle partitioner.

## Workloads

- Zipf exponents: 0.5, 1.0, 1.5 and 2.0.
- Defaults: 100,000 rows, key domain 2,000, 36 partitions.
- Strategies: MurmurHash3 baseline, BPAG-R oracle-estimate, BPAG-R sampled 3%, BPAG-R sampled 15%.
- Exact per-key counts are used only for the oracle diagnostic and correctness verification.
- Sampled policies use the package's Algorithm 1/2 routines and MurmurHash3 fallback for keys absent from the sample-derived plan.

## Run from the WSL project root

```bash
bash BD03_Package20_BPAGR_Fidelity_and_Reproduction/run_package20.sh
```

Optional workload controls:

```bash
BD03_P20_ROWS=100000 BD03_P20_DOMAIN=2000 BD03_P20_PARTITIONS=36 \
bash BD03_Package20_BPAGR_Fidelity_and_Reproduction/run_package20.sh
```

## Outputs

`results/bpag_fidelity_reproduction_v1/run_TIMESTAMP/`

- `algorithm_fidelity_audit.csv`
- `partition_balance.csv`
- `sampling_diagnostics.csv`
- `correctness.csv`
- `eq9_eq11_diagnostics.csv`
- `workload_profile.csv`
- `package20_summary.json`
- `package20_report.txt`

## Correct interpretation

A lower max/mean load ratio or coefficient of variation indicates more even record distribution under the tested key-to-partition mapping. It is not evidence of runtime speedup. Report the fidelity audit limitations alongside any results. Do not call this a complete BPAG paper reproduction until the open deviations and actual Spark shuffle integration are resolved.
