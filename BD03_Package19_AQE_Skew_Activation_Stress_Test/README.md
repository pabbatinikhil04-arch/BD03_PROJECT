# BD-03 Package 19 — AQE Skew-Join Activation Stress Test

## Why this package exists
Package 18 found no skew-partition reader in the final plans of its nine selected-key JOB pairwise joins. Several plans chose broadcast hash joins or ordinary sort-merge joins. Package 19 isolates that question using a controlled join input with one key that is frequent on **both** sides, disables broadcast, forces shuffle-based execution and sets deliberately low AQE skew thresholds.

## Workload
- One hot key (`movie_id=0`) appears 12,000 times on the left and 40 times on the right.
- 127 light keys each appear 200 times on the left and 10 times on the right.
- Exact expected inner-join pair counts are computed analytically and checked against Spark output.
- 36 shuffle partitions, one warm-up and five measured runs.

## Strategies
1. `AQE_SKEW_ON`: AQE and skew optimization enabled; broadcast/coalescing disabled; 16KB diagnostic threshold and factor 2.
2. `AQE_SKEW_OFF`: AQE enabled but skew optimization disabled.
3. `STATIC_SORTMERGE`: AQE and broadcast disabled.

Thresholds are intentionally aggressive to test activation. They are not production settings.

## Run
From Windows CMD, extract the ZIP into `D:\SEM6\BIG DATA ANALYTICS\PROJECT`, then open Ubuntu 22.04 WSL. In WSL:

```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package19_AQE_Skew_Activation_Stress_Test/run_package19.sh
```

Outputs are written to a new timestamped directory under `results/aqe_skew_activation_v1/`. No earlier output is overwritten.

## Inspect

```bash
LATEST="$(find results/aqe_skew_activation_v1 -maxdepth 1 -type d -name 'run_*' | sort | tail -1)"
cat "$LATEST/package19_summary.json"
cat "$LATEST/package19_report.txt"
cat "$LATEST/input_partition_distribution.csv"
cat "$LATEST/hot_key_profile.csv"
cat "$LATEST/strategy_summary.csv"
cat "$LATEST/correctness.csv"
cat "$LATEST/execution_plans.csv"
```

## Interpretation
A zero correctness-failure count verifies semantic result equality for the constructed inner join. The separate `aqe_skew_reader_activated` plan flag answers whether Spark actually applied skew partition splitting. A successful run does not guarantee that this flag is true. Timing results are local single-node descriptive measurements, not evidence of statistical significance or multi-node scaling.

This workload is synthetic and controlled. It is intended to diagnose AQE activation mechanics, not to substitute for the required TPC-DS, Zipf or JOB multiway experiments.
