# BD-03 Live Demo Guide (15 minutes)

## Purpose
Present the reproducible evidence, demonstrate the Spark 3.5 Catalyst diagnostic, and state the unresolved deliverable gates precisely. This is a read-only walkthrough of existing outputs; it does not rerun the costly benchmarks or modify results.

## Before the demo
- Ensure `results/job_cost_telemetry_v1/run_20261226_050619` exists.
- Ensure the latest Package 20, 21, 22 and 23 result folders exist.
- Open a WSL Ubuntu 22.04 terminal at the project root.
- Optional: open Spark SQL physical plan output from Package 23 in a second terminal.

## Run the read-only evidence inventory
```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package24_Final_Report_Presentation_Demo/run_final_demo.sh
```

## 15-minute sequence
| Time | Action | Evidence to show |
|---|---|---|
| 0:00–1:30 | State problem and novelty | Per-key-group choice among no change, salting, broadcast and BPAG-style routing. |
| 1:30–3:00 | Explain workloads | TPC-DS SF1, Zipf s=.5/1/1.5/2, and 18 bounded IMDb JOB multiway workloads. |
| 3:00–5:00 | Show SQL benchmark | AQE fastest in 16/18 workloads in expanded JOB matrix; 90 strategy summaries and correctness validations. |
| 5:00–6:30 | Show controlled skew | Package 21 balance/replication table; say explicitly this is logical pair allocation, not SQL runtime. |
| 6:30–8:00 | Show BPAG audit | Package 20 fidelity audit; explain single hot key cannot be split by one-key/one-partition mapping. |
| 8:00–10:00 | Show cost model | Package 22 LOCO exact accuracy 55.56%; within 10% regret 66.67%; MAPE gate passed, Spearman gate not met. |
| 10:00–12:00 | Show statistics | Friedman χ²=55.778, df=4, p=2.23e-11; AQE average rank 1.278; Holm-adjusted pairwise tests. |
| 12:00–13:30 | Show Catalyst proof | `BD03PlanAuditRule` observed 108 times; read-only rule; physical plan and no skew reader. |
| 13:30–15:00 | Close honestly | State limitations and specific next engineering steps; do not call this a completed deployable selector. |

## Exact result files
```bash
LATEST14="results/job_cost_telemetry_v1/run_20261226_050619"
LATEST20="$(find results/bpag_fidelity_reproduction_v1 -maxdepth 1 -type d -name 'run_*' | sort | tail -1)"
LATEST21="$(find results/integrated_strategy_feasibility_v1 -maxdepth 1 -type d -name 'run_*' | sort | tail -1)"
LATEST22="$(find results/package22_cost_model_selector_v1 -maxdepth 1 -type d -name 'run_*' | sort | tail -1)"
LATEST23="$(find results/package23_catalyst_statistics_v1 -maxdepth 1 -type d -name 'run_*' | sort | tail -1)"

cat "$LATEST20/package20_report.txt"
cat "$LATEST21/package21_report.txt"
cat "$LATEST22/package22_report.txt"
cat "$LATEST23/package23_statistics_report.txt"
cat "$LATEST23/catalyst_physical_plan.txt"
```

## Demo safety / accuracy checklist
- Never describe Package 21 idealized broadcast allocation as SQL BroadcastHashJoin runtime.
- Never describe Package 20 as a full reproduction of Yang et al.
- Never describe the Package 23 read-only rule as a cost-based strategy selector.
- State that experiments ran on one local WSL Spark worker, not a multi-node lab cluster.
- Report selector thresholds as not met; do not substitute the stronger training-only baseline for the LOCO model.
- Retain the timestamped output folders and raw CSVs.
