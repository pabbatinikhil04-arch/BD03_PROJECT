# BD-03 Package 21 — Integrated Four-Strategy Feasibility Audit

## Purpose
Compare No Change, Salting, BPAG-R-style key routing, and Broadcast over the same
controlled two-sided synthetic Zipf join workloads. The benchmark reports exact
per-key join-pair work, partition-load distributions, strategy feasibility, and
estimated replicated input volume.

## Run
From the project root in WSL:

```bash
bash BD03_Package21_Integrated_Strategy_Feasibility_Benchmark/run_package21.sh
```

Optional controls:

```bash
BD03_P21_ROWS_PER_SIDE=30000 BD03_P21_DOMAIN=1000 BD03_P21_PARTITIONS=36 \
BD03_P21_SALT_FACTOR=8 BD03_P21_BROADCAST_MAX_ENTRIES=50000 \
 bash BD03_Package21_Integrated_Strategy_Feasibility_Benchmark/run_package21.sh
```

## Output files
- `package21_summary.json`: run metadata, correctness status, scope limitations.
- `package21_report.txt`: human-readable run summary.
- `workload_profile.csv`: left/right sizes, key skew, join cardinality and broadcast eligibility.
- `strategy_feasibility.csv`: each strategy's feasibility, partition metrics and replication estimates.
- `partition_loads.csv`: per-partition logical output-pair load.
- `correctness.csv`: exact expected/observed per-key join-pair signature checks.
- `descriptive_tradeoffs.csv`: best-balance and lowest-replication diagnostics, not a trained selector.
- `scope_boundaries.csv`: explicit AQE boundary.

## Method and careful interpretation
Each side contains `rows_per_side` deterministic Zipf-distributed key records. Spark
RDD `reduceByKey` obtains exact left/right frequencies. For each common key `k`,
expected logical join output cardinality is `L_k * R_k`. The Cartesian output is not
materialized; all strategy load allocations must conserve this exact per-key pair
mass and pass a SHA-256 signature comparison.

- No Change hashes each join key to one partition.
- Salting selects the top 1% of keys by expected join-pair work and divides each
  selected key's exact logical pair mass across `salt_factor` lanes. Replicated
  smaller-side hot-key rows are an estimate, not measured network bytes.
- BPAG-R uses the existing adapted driver-side oracle planner from Package 20.
  It is a one-destination-per-key upper-bound plan, not exact paper reproduction.
- Broadcast uses a real PySpark broadcast variable containing the smaller-side
  frequency map, then calculates output contributions from idealized balanced
  probe-side chunks. Pair-RDD records use Spark's required `(key, value)` shape.
  The feasibility estimate applies to frequency-map entries, not raw input rows.
  The benchmark does not execute Spark SQL's physical `BroadcastHashJoin` operator.
- AQE is not executed because this package uses an RDD-level logical workload
  replay. Use the earlier SQL/DataFrame AQE packages for AQE measurements.

**Do not report these outputs as SQL runtime, Catalyst behavior, full BPAG paper
reproduction, or multi-node performance.** The package is intended to expose the
trade-off between skew relief and replication feasibility before wiring strategies
into Spark SQL and measuring end-to-end execution.

## Reproducibility
The workload seeds are fixed. Output goes to a fresh UTC timestamp directory under
`results/integrated_strategy_feasibility_v1/`. The pipeline refuses to continue on
input-count, per-key join-pair, or partition-load conservation failures.
