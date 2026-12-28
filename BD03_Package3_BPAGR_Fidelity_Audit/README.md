# BD-03 Package 3 — BPAG-R Fidelity Audit

This package follows Package 2 (bounded JOB multiway workloads). It provides a transparent BPAG paper-inspired core, unit tests, a local synthetic smoke test, and a Spark 3.5 PySpark RDD-level benchmark.

## Included

- Algorithm 1-style per-partition step-size sampling.
- Algorithm 2 estimated key frequencies (`sampled_count / sample_ratio`).
- Equation (11) raw partition-count recommendation.
- Algorithm 3-inspired high-weight key (HWKP) assignment.
- Algorithm 4 low-weight key MurmurHash and collision probing (LWKP).
- Algorithm 5 routing lookup order: high-weight map `R`, low-weight conflict map `Tc`, then hash fallback.
- Synthetic Zipf partition-distribution comparison using 36 target partitions.
- Spark 3.5 `RDD.partitionBy` benchmark with one warm-up and five measured runs per strategy, and exact key-count correctness checks.

## Important limits

This is not a complete reproduction of the authors' modified Spark 2.4.8 implementation. It does not patch Spark's JVM shuffle code and does not create the required Catalyst optimizer rule. It also does not recreate the authors' exact Figure 8 dataset or original cluster. The implementation records these limits in `paper_fidelity_audit.csv`.

The Equation (11) code reports the raw equation result and flags that the paper's near-coprime/GCD adjustment is not reproduced. The benchmark uses the explicitly configured 36 target partitions rather than silently using a potentially very large raw equation result.

A Spark RDD-level stand-in is not equivalent to the Catalyst rule named in the BD-03 instructions. Any scope substitution requires guide approval.

## Run

From the WSL Ubuntu shell:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package3_BPAGR_Fidelity_Audit/run_package3.sh
```

No pip installs or external downloads are required. The package uses the installed Spark 3.5.7 and Python 3.10. It runs 100,000 synthetic records, 2,000 distinct keys, Zipf s=1.0, 15% sampling, 36 partitions, one warm-up and five measured runs per strategy. Output is written to a new timestamped folder under `results/bpag_r_fidelity_audit_v1/`.
