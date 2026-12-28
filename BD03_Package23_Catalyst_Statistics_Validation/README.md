# BD-03 Package 23 — Catalyst Hook and Statistical Validation

## Purpose

Package 23 follows the successful Package 22 execution. It does two separate tasks using the existing evidence:

1. Runs inferential comparisons over the **measured Package 14 Spark SQL timings** for DEFAULT, AQE, BROADCAST, REPARTITION and SALTED.
2. Builds and runs a **read-only Spark 3.5 Catalyst optimizer extension** that confirms a custom optimizer-rule hook can inspect Join and Aggregate logical-plan nodes. It then runs a small three-level Spark SQL scale sweep with exact join-pair mass validation.

It does not modify prior results. It creates a new timestamped directory under `results/package23_catalyst_statistics_v1/`.

## Package 22 evidence to carry forward

The user's Package 22 run reported:

- 12/12 tests passed and the actual Package 14 input was accepted.
- Per-strategy cost-model MAPE target (<=25%) passed.
- Per-strategy runtime Spearman target (>=0.80) was not met.
- Leave-one-expansion-cohort-out selector: 55.56% exact-winner accuracy, 66.67% within 10% regret, mean regret 4.796%, maximum regret 18.469%.
- Training-only global policy: 77.78% exact winner accuracy, 100% within 10% regret, mean regret 0.788%, maximum regret 6.274%.

The LOCO model should **not** be described as meeting the selector target. The package compares it to the training-only policy so this negative result stays visible.

## Statistical methods

- Friedman omnibus rank test over 18 matched workloads and five strategies; chi-square p-value is an approximation.
- Paired two-sided exact Wilcoxon signed-rank comparisons on per-workload median runtime. Ten pairwise comparisons are Holm-adjusted.
- Rank-biserial effect size is reported for each paired comparison. Positive A-minus-B means A was slower.
- Nemenyi average-rank critical-difference screen uses the conventional tabulated q=2.728 approximation for five strategies at alpha=.05. This is a critical-difference screen, **not** an exact adjusted p-value.
- All runtime strategies in this analysis must pass Package 14 correctness checks.

## Catalyst extension scope

The Scala extension injects a Spark SQL optimizer rule through `SparkSessionExtensions.injectOptimizerRule`. The rule counts logical `Join` and `Aggregate` nodes and returns the input plan unchanged.

This is a JVM/Catalyst **hook and plan-observability proof**, not the final BD-03 selector. It does not rewrite plans, inject a custom physical join strategy, change exchanges, implement a custom shuffle partitioner, alter AQE, or execute BPAG-R in SQL. A passing result only establishes that the Spark 3.5 optimizer extension mechanism is callable from this project.

The scale sweep uses synthetic two-sided skewed keys at 5k, 10k and 20k rows per side, with one warmup and five measured runs per scale. It validates exact join-pair mass; it is not the JOB production-scale benchmark.

## Requirements

- Existing BD-03 project root and successful Package 14 result under `results/job_cost_telemetry_v1/run_*`.
- Successful Package 22 result under `results/package22_cost_model_selector_v1/run_*`.
- Spark 3.5.x distribution (the benchmark history uses Spark 3.5.7), Java 17, Python 3.10+, Scala compiler jars included in `$SPARK_HOME/jars`, and `jar` command.
- No external Python libraries are required by the statistical module. PySpark is supplied by Spark's `spark-submit`.

## Run

From WSL Ubuntu 22.04, in the project root:

```bash
bash BD03_Package23_Catalyst_Statistics_Validation/run_package23.sh
```

Optional explicit paths:

```bash
BD03_PACKAGE23_PACKAGE14_INPUT="results/job_cost_telemetry_v1/run_20261226_050619" \
BD03_PACKAGE23_PACKAGE22_INPUT="results/package22_cost_model_selector_v1/run_20261226_062550_319660" \
bash BD03_Package23_Catalyst_Statistics_Validation/run_package23.sh
```

## Outputs

- `friedman_omnibus.csv`
- `paired_wilcoxon_holm.csv`
- `nemenyi_critical_difference.csv`
- `workload_strategy_ranks.csv`
- `between_workload_repeatability.csv`
- `package22_model_gate_detail.csv`
- `catalyst_plan_audit.csv`
- `catalyst_physical_plan.txt` and `catalyst_optimized_plan.txt`
- `catalyst_scale_timings.csv` and `catalyst_scale_summary.csv`
- `package23_summary.json` and `package23_statistics_report.txt`

## Interpretation guardrails

Do not claim that the read-only Catalyst rule implements the cost-model selector or mitigates skew. Do not claim that the synthetic scale sweep establishes multi-node performance. Do not replace the measured Package 14 SQL evidence with Package 21's logical join-pair allocation metrics. If the selector gates remain unmet, report them as unmet.
