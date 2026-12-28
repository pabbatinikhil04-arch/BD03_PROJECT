# BD-03 Statistical Evaluation and Cost-Component Analysis v1

This package analyzes the completed Oracle and sampled per-key-group benchmark campaigns. It does **not** start Spark and does not rerun any benchmark.

## Required project inputs

- `results/per_key_group_benchmark_v1/per_key_group_strategy_summary.csv`
- `results/sampled_key_benchmark_v1/15pct_seed42/sampled_key_benchmark_summary.csv`
- `results/per_key_group_benchmark_v1/event_extraction_v1/per_key_group_event_metrics.csv`

The script validates the expected keys, strategies, run counts, and correctness columns before producing results.

## Outputs

Saved under `results/statistical_component_evaluation_v1/`:

- Oracle and sampled strategy descriptive summaries
- Paired exact Wilcoxon signed-rank comparisons with Holm correction
- Friedman tests with tie correction and Nemenyi critical-difference summaries
- Per-dataset Friedman results
- Common-three-strategy Oracle-versus-sampled winner agreement and descriptive regret
- Observed per-key cost-component profiles from Spark event metrics
- Spearman associations between observed cost components and median runtime
- Human-readable report and JSON manifest

## Run from Windows CMD

Extract the ZIP into `D:\SEM6\BIG DATA ANALYTICS\PROJECT`, then run:

```cmd
cd /d "D:\SEM6\BIG DATA ANALYTICS\PROJECT"
BD03_Statistical_Component_Evaluation\run_evaluation.cmd
```

The CMD launcher calls WSL using `%SystemRoot%\System32\wsl.exe`, avoiding PATH lookup problems.

## Run directly in WSL

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Statistical_Component_Evaluation/run_evaluation.sh
```

No additional Python packages are required.

## Statistical interpretation and limitations

- Wilcoxon tests are paired by key within each benchmark campaign. Exact two-sided signed-rank p-values are computed by a dynamic-programming sign-permutation distribution.
- Friedman tests use key groups as blocks; a tie correction is applied. Nemenyi results use the conventional approximate critical-q values documented in the report.
- The 26 heavy keys are nested in only three Zipf distributions. Treat pooled and per-dataset significance results as exploratory, not as proof of generalization to independent real-world workloads.
- Oracle and sampled campaigns ran separately. Their common-strategy comparisons are descriptive, not causal speedup claims.
- Exact-frequency split and sampled-estimate split are different methods and are never combined into one statistical treatment.
- Event CPU, shuffle, spill, and imbalance measures are observed after execution. They are diagnostic cost components, not pre-execution selector inputs.
- This package does not implement the evaluator's full cost-term ablation experiment or a Catalyst rule. It produces the statistical and component evidence needed to plan those next tasks without data leakage.
