# BD-03 Package 13 — Grouped Cohort Selector Validation

## Purpose

Consumes the completed Package 12 artifacts and performs a grouped leave-one-expansion-cohort-out policy evaluation. In each fold, the policy is selected using two cohorts and tested only on the third cohort. This avoids randomly splitting related workload templates from the same cohort across train and test.

## Inputs

The latest complete run under `results/job_expanded_multiway_v1/run_*`:

- `package12_summary.json`
- `workload_features.csv`
- `multiway_benchmark_summary.csv`
- `multiway_correctness_validation.csv`

The script validates 18 workloads, 90 strategy rows, five strategies per workload, five measured runs, positive finite median times, and all 90 correctness records/checksums.

## Outputs

Written to `results/package13_grouped_cohort_selector_v1/run_TIMESTAMP/`:

- `selector_workload_dataset.csv` — joined workload features, empirical winners, medians and per-strategy regrets.
- `fixed_policy_comparison.csv` — fixed strategy baselines across all 18 workloads.
- `cohort_policy_comparison.csv` — per-cohort fixed policy comparison.
- `loco_fold_summary.csv` — training-selected policy and held-out cohort metrics.
- `loco_workload_predictions.csv` — one held-out policy prediction per workload.
- `package13_summary.json` and `package13_report.txt`.

## Run

From WSL:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package13_Grouped_Cohort_Selector_Validation/run_package13.sh
```

Optional explicit source run:

```bash
bash BD03_Package13_Grouped_Cohort_Selector_Validation/run_package13.sh --input-run results/job_expanded_multiway_v1/run_20261226_045106
```

## Interpretation limits

There are only three cohort-level folds. The 18 workload variants are related query templates, not 18 independent datasets. Metrics are workload-level policy results, not per-key selector accuracy. The package does not add BPAG-R timing, Catalyst/JVM integration, full JOB-scale tests or multi-node execution. It does not train or claim a production selector.
