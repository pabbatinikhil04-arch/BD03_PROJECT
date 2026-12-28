# BD-03 Package 1 — Cost Model Completion

This package completes the next cost-model work package using the existing BD-03 project outputs. It does **not** launch Spark, re-run the Oracle benchmark, re-run the sampled benchmark, or modify existing experiment CSVs.

## What it does

1. Validates Oracle and sampled per-key strategy summaries, correctness CSVs, and the three-dataset Oracle-coverage table.
2. Reads the already extracted Oracle Spark event metrics and creates a diagnostic join to Oracle medians.
3. Derives declared **pre-execution proxy terms** from estimated key frequency, dataset statistics, Parquet byte sizes, partition settings and strategy topology:
   - Shuffle proxy: estimated key input bytes times a declared strategy-plan multiplier.
   - CPU-work proxy: estimated key frequency times a declared operation multiplier.
   - Broadcast replication estimate: customer Parquet bytes times configured executor-copy assumption.
   - Imbalance proxy: estimated key frequency relative to average partition capacity, adjusted by the declared salt/split parallelism.
4. Fits a low-dimensional Ridge model on log runtime, using dataset-held-out evaluation (LODO).
5. Reports MAPE, Spearman, per-key selector accuracy, mean regret and groups within 10% regret separately for Oracle and sampled campaigns.
6. Performs pre-execution cost-term ablations by dropping one proxy term at a time and refitting on each training fold.
7. Produces a common-three-strategy Oracle/Sampled winner-transfer summary.

## Important methodological boundaries

- The model's predictors are pre-execution features/proxies. Actual CPU, shuffle, spill, GC, memory and elapsed-time fields from event logs are used only in a separate diagnostics CSV and are never predictors.
- Parquet file size is a planning proxy; it is not identical to Spark's serialized `BroadcastExchange` data size. Replication bytes are estimated, not measured. The default copy assumption is 1 for the recorded local single-executor environment.
- Multipliers for the strategy topology proxies are explicit modelling assumptions in `scripts/run_package1.py`. They are not claimed as measured physical bytes or operation counts. They should be sensitivity-tested and documented with your guide.
- Only three synthetic Zipf datasets and 26 isolated heavy-key groups are currently available for LODO. These are not 26 independent real-world workloads.
- Exact-frequency Split and sampled-estimate Split are different methods and remain separate campaigns.
- A report that says `PASS` means input checks and package execution succeeded. Evaluator metric targets are reported separately as `PASS` or `NOT_MET`.
- This package does not complete JOB multiway workloads, paper-faithful BPAG-R validation, Catalyst integration, SF5–SF10 or multi-node testing.

## Required existing project inputs

The project must already contain:

- `results/per_key_group_benchmark_v1/per_key_group_strategy_summary.csv`
- `results/per_key_group_benchmark_v1/per_key_group_validation.csv`
- `results/per_key_group_benchmark_v1/event_extraction_v1/per_key_group_event_metrics.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_summary.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_validation.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_oracle_coverage.csv`
- `results/skew_statistics.csv`
- `data/dataset/<dataset>/store_sales.parquet` for the three Zipf datasets
- `data/dataset/tpcds-sf1/customer.parquet`

Your previous logs showed NumPy 1.21.5. The package requires NumPy >=1.21 and Python 3.10+.

## Install location

Extract the ZIP directly into the project root:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT`

The package folder must be:

`BD03_Package1_Cost_Model_Completion`

Do not extract it inside `results`.

## Run from Ubuntu WSL (recommended)

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package1_Cost_Model_Completion/run_package1.sh
```

## Run from Windows CMD

```cmd
cd /d "D:\SEM6\BIG DATA ANALYTICS\PROJECT"
BD03_Package1_Cost_Model_Completion\run_package1.cmd
```

The CMD launcher invokes `%SystemRoot%\System32\wsl.exe` directly to avoid the `wsl` PATH issue encountered previously.

## Outputs

A new timestamped folder is created under:

`results/package1_cost_model_completion_v1/run_YYYYMMDD_HHMMSS/`

Key outputs:

- `package1_cost_model_completion_report.txt`
- `package1_manifest.json`
- `input_audit.csv` and `sampled_oracle_coverage_input.csv`
- `oracle_preexecution_cost_features.csv`
- `sampled_preexecution_cost_features.csv`
- `oracle_lodo_predictions.csv`
- `sampled_15pct_seed42_lodo_predictions.csv`
- `oracle_selector_decisions.csv`
- `sampled_15pct_seed42_selector_decisions.csv`
- `oracle_model_metrics.csv`
- `sampled_15pct_seed42_model_metrics.csv`
- `preexecution_cost_term_ablation_lodo.csv`
- `oracle_observed_event_component_audit.csv`
- `broadcast_replication_size_estimates.csv`
- `oracle_sampled_common_three_transfer.csv`
- full-fit coefficients for both campaigns

To show the report in WSL:

```bash
LATEST="$(cat results/package1_cost_model_completion_v1/latest_run.txt)"
cat "$LATEST/package1_cost_model_completion_report.txt"
```

## Configuration overrides

Defaults match the reported local experiments: 10 partitions, 8 salt buckets, one local executor copy and Ridge alpha 1.0.

```bash
BD03_PARTITIONS=10 BD03_SALT_BUCKETS=8 BD03_REPLICATION_COPIES=1 \
BD03_PACKAGE1_RIDGE_ALPHA=1.0 \
bash BD03_Package1_Cost_Model_Completion/run_package1.sh
```

Do not tune parameters against the held-out dataset and then report the same folds as unbiased evaluation. Preserve all timestamped outputs.
