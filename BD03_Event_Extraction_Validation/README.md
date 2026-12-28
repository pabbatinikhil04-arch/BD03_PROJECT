# BD-03 Event Extraction and Validation Bundle

Version: 1.0.0  
Purpose: extract Spark task metrics for the already-completed BD-03 per-key-group benchmark and validate that the event metrics map to the benchmark run records.

## What this bundle does

1. Reads the existing Spark event logs in `logs/spark-events-local/per_key_group_v1/`.
2. Reads the existing benchmark CSVs in `results/per_key_group_benchmark_v1/`.
3. Maps successful Spark task metrics to the benchmark `job_group_id` values.
4. Aggregates task, stage, shuffle, CPU, GC, spill and memory measurements per benchmark action.
5. Checks benchmark row counts, correctness results, strategy summaries, plan evidence and event-metric mapping.
6. Writes a readable validation report and machine-readable CSV/JSON outputs.

**It does not run Spark, rerun the benchmark, change your original CSV files, or overwrite your V3 results.** It uses Python's standard library only; no `pip install` is required.

## Required project layout

Extract the ZIP into:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT`

After extraction, this folder should exist:

`D:\SEM6\BIG DATA ANALYTICS\PROJECT\BD03_Event_Extraction_Validation`

The pipeline expects the project to already contain:

- `results/per_key_group_benchmark_v1/per_key_group_runs.csv`
- `results/per_key_group_benchmark_v1/per_key_group_validation.csv`
- `results/per_key_group_benchmark_v1/per_key_group_strategy_summary.csv`
- `results/per_key_group_benchmark_v1/per_key_group_exhaustive_best.csv`
- `results/per_key_group_benchmark_v1/physical_plan_audit.csv`
- `logs/spark-events-local/per_key_group_v1/` containing the event log from the completed benchmark.

The benchmark output you showed had 624 run rows (520 measured + 104 warm-up), 104 strategy validation rows, 104 strategy summaries and 104 physical-plan audit rows. The validator checks these counts rather than silently assuming success.

## Recommended execution: WSL Ubuntu terminal

Open Ubuntu 22.04 (WSL), then run:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
chmod +x BD03_Event_Extraction_Validation/run_event_pipeline.sh
bash BD03_Event_Extraction_Validation/run_event_pipeline.sh
```

That is the preferred method because the Spark event logs and project files are already under the WSL-mounted D: drive.

## Alternative: Windows CMD

Open Command Prompt and run:

```cmd
cd /d "D:\SEM6\BIG DATA ANALYTICS\PROJECT"
BD03_Event_Extraction_Validation\run_event_pipeline.cmd
```

The CMD launcher delegates the work to WSL Ubuntu. Do not run the Python scripts with Windows Python against `/mnt/d` paths.

## Compile-check only

To syntax-check the scripts without extracting any logs:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
python3 -m py_compile \
  BD03_Event_Extraction_Validation/scripts/extract_event_metrics.py \
  BD03_Event_Extraction_Validation/scripts/validate_event_metrics.py
```

A successful compile check produces no output and returns exit code 0.

## Output files

Created under:

`results/per_key_group_benchmark_v1/event_extraction_v1/`

- `per_key_group_event_metrics.csv` — one row for each benchmark action/job-group ID, including warm-up and measured runs.
- `event_log_mapping_audit.csv` — event file, task, job and mapping counters.
- `event_metrics_validation_report.txt` — readable PASS/FAIL report.
- `event_metrics_validation_checks.csv` — individual validation checks.
- `event_metrics_manifest.json` — run counts, check counts and overall status.

The two original per-key benchmark scripts' outputs remain unchanged.

## Expected passing validation

The validator checks:

- 624 benchmark run rows: 520 measured and 104 warm-up.
- 104 per-key strategy validation rows; all must pass with zero mismatches.
- 104 strategy summaries; five measured runs per strategy/key.
- 26 exhaustive-best key records.
- 104 physical-plan audit records; all explicit broadcast plans must contain BroadcastHashJoin.
- 624 event-metric rows and unique job-group IDs.
- Full run/event job-group ID alignment.
- No benchmark job group without mapped successful task metrics.
- No ambiguous task-to-job-group mappings.
- Non-negative numeric metrics and at least some populated shuffle/CPU measurements.

Some individual actions can legitimately have zero for an individual metric (for example, no spill). The validator checks aggregate metric population, not that every task spills or shuffles.

## Important notes

1. Run this only after the benchmark Spark application has stopped. The extractor rejects `.inprogress` event logs by default because they may be incomplete.
2. If the event-log directory contains multiple applications, the extractor maps only job-group IDs that appear in your benchmark run CSV. Unrelated job groups are ignored.
3. Spark's event log records successful task attempts. The extractor removes duplicate successful attempts and retains the highest successful stage attempt for each stage partition to avoid double-counting retries.
4. The `max_stage_max_median_ratio` is computed from task wall durations grouped by stage. It is a task-imbalance indicator, not the evaluator's exact max/median task-time metric unless the same definition is explicitly adopted in the report.
5. `max_peak_execution_memory_bytes` is the maximum recorded task peak execution memory across the mapped tasks. It is not a measurement of total executor heap usage.
6. `shuffle_read_bytes` is remote bytes read plus local bytes read. `shuffle_write_bytes` is Spark's reported shuffle bytes written.
7. A PASS here establishes successful event extraction and data alignment. It does not establish cost-model accuracy, selector accuracy, BPAG paper fidelity or evaluator-wide project completion.
8. This benchmark is the isolated-key workload you already ran. Do not describe its per-key measurements as an end-to-end query benchmark.

## Troubleshooting

- **Missing event directory:** confirm the benchmark ran with event logging enabled and completed in `logs/spark-events-local/per_key_group_v1/`.
- **`.inprogress` event log:** make sure the benchmark process has exited normally; do not extract while Spark is still running.
- **Missing benchmark CSV:** do not rerun this pipeline until the per-key benchmark output files are restored.
- **No mapped metrics / ambiguous tasks:** retain the event log and report. Do not force a PASS by discarding unmatched tasks; inspect the Spark job/stage ownership before cost-model calibration.
- **Permission error:** run `chmod +x` on the shell script from WSL.

## Next project step after PASS

Use `per_key_group_event_metrics.csv` together with the Oracle key features and per-key strategy medians to build the per-key cost model, then evaluate held-out-dataset MAPE, Spearman, selector accuracy and regret. Do not use post-execution shuffle/CPU/runtime measurements as pre-execution model inputs.
