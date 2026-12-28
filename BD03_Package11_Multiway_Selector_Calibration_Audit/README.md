# BD-03 Package 11 — Multiway Selector Calibration Audit

## Purpose
This package converts the completed Package 10 JOB benchmark medians and correctness checks into a canonical selector-audit dataset. It compares retrospective fixed policies against the empirical fastest strategy on each of the three bounded workloads.

**It does not train a predictive selector.** Three workload classes are not enough for a credible held-out model evaluation. The package records that limitation rather than claiming the selector targets have been met.

## Input
The latest completed run under:

`results/job_multiway_groupby_v1/run_*/`

Required files:
- `package10_summary.json`
- `multiway_benchmark_summary.csv`
- `multiway_correctness_validation.csv`

The run must report successful Package 10 status, all five strategies per workload, and a PASS correctness row for every measured strategy.

## Run from WSL
```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package11_Multiway_Selector_Calibration_Audit/run_package11.sh
```

No Spark job is launched. Package 11 is a local Python analysis of the already completed Package 10 output.

## Outputs
Created under:

`results/package11_selector_calibration_v1/run_TIMESTAMP/`

- `selector_training_dataset.csv` — canonical per-workload/per-strategy feature and empirical-label table.
- `workload_empirical_decisions.csv` — fastest measured strategy and regret for each fixed strategy.
- `fixed_policy_regret_summary.csv` — retrospective policy scorecard.
- `selector_calibration_limitations.csv` — scope and evidence limitations.
- `package11_summary.json` and `package11_report.txt` — machine-readable and human-readable summaries.

## Interpretation rules
- Empirical winner means lowest observed median in that workload, not a prospective prediction.
- Fixed-policy accuracy is measured against those empirical winners and is not held-out selector accuracy.
- Within-10% rate is a regret diagnostic, not proof of the project's broader target.
- Package 10 has no BPAG-R timing row; this package does not invent one.
- Package 10 is a bounded, single-node PySpark prototype. It is not Catalyst/JVM or multi-node validation.
- Preserve raw results. Do not rewrite, delete, or replace Package 10 outputs.

### Import-path note (fixed build)

The tests import `package11_core` directly from this package's own `scripts`
directory. This avoids a collision with the main project’s separate top-level
`scripts` package when Package 11 is executed from the project checkout. The
launcher also prepends the package-local `scripts` directory to `PYTHONPATH`.
