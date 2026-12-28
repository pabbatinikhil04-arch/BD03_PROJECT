# BD-03 Cost-Term Ablation and Evidence Audit v1

This package performs an **offline analysis** using the Oracle per-key benchmark, its extracted Spark event metrics, and the completed 15%-sample benchmark. It does not launch Spark and does not rerun the 520 Oracle or 520 sampled measurements.

## What it produces

The package:

1. Validates the expected Oracle and sampled benchmark CSVs and correctness checks.
2. Joins the 520 measured Oracle benchmark runs with Spark event metrics by exact `job_group_id`.
3. Builds 104 per-key/per-strategy observed cost-component profiles.
4. Performs exploratory leave-one-dataset-out explanatory regressions with observed shuffle, CPU, imbalance, spill, GC and peak-memory terms.
5. Reports component/runtime associations and descriptive Oracle-versus-sampled timing comparisons for the three common strategies.
6. Keeps `EXACT_FREQ_SPLIT_AGG` and `SAMPLED_ESTIMATE_SPLIT_AGG` separate.

## Critical interpretation limits

- The component regression uses **post-execution** Spark metrics. It is an explanatory component-ablation diagnostic, **not** a deployable pre-execution selector and not evidence that the selector can know CPU/shuffle/memory before a query runs.
- The current event schema does not contain measured broadcast replication bytes. The report explicitly marks the replication-byte ablation unavailable. A broadcast plan flag is not a byte measurement.
- Oracle and sampled campaigns ran separately. Their timing differences are descriptive, not causal speedup claims.
- The data covers isolated heavy-key microbenchmarks from three Zipf datasets, not full multiway joins or independent real-world workloads.
- This package does not implement the Spark Catalyst rule, JOB multiway workloads, paper-faithful BPAG-R reproduction, SF5-SF10 or multi-node tests.

## Extraction location

Extract this folder directly into:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT`

The resulting path must be:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT\BD03_Cost_Term_Ablation`

Do not extract it inside `results`.

## Run from Windows CMD

```cmd
cd /d "D:\SEM6\BIG DATA ANALYTICS\PROJECT"
BD03_Cost_Term_Ablation\run_ablation.cmd
```

The CMD launcher calls WSL using `%SystemRoot%\System32\wsl.exe`, avoiding reliance on the Windows PATH entry for `wsl`.

## Run directly from Ubuntu WSL

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Cost_Term_Ablation/run_ablation.sh
```

No `pip install` is needed. Python 3.10+ standard library only.

## Inputs expected

- `results/per_key_group_benchmark_v1/per_key_group_runs.csv`
- `results/per_key_group_benchmark_v1/per_key_group_strategy_summary.csv`
- `results/per_key_group_benchmark_v1/per_key_group_validation.csv`
- `results/per_key_group_benchmark_v1/per_key_group_exhaustive_best.csv`
- `results/per_key_group_benchmark_v1/event_extraction_v1/per_key_group_event_metrics.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_runs.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_summary.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_validation.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_exhaustive_best.csv`

## Output location

Each run creates a new timestamped folder under:

`results/cost_term_ablation_v1/run_YYYYMMDD_HHMMSS/`

It also updates `results/cost_term_ablation_v1/latest_run.txt`.

Main outputs:

- `oracle_measured_runs_with_event_metrics.csv`
- `oracle_cost_component_profiles.csv`
- `observed_component_runtime_associations.csv`
- `observed_component_ablation_lodo.csv`
- `observed_component_ablation_summary.csv`
- `oracle_sampled_common_strategy_timing.csv`
- `cost_term_ablation_report.txt`
- `cost_term_ablation_manifest.json`

Read the report before using any results in the project paper. A processing PASS does not mean every evaluator deliverable is complete.
