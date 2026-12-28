# BD-03 Per-Key-Group Cost Model Design

## Purpose

This package consumes the already completed per-key-group benchmark and the validated Spark event extraction. It does not launch Spark and does not rerun the benchmark.

## Prediction target

The target is the median measured elapsed time for the benchmark's isolated heavy-key join-plus-aggregation microbenchmark.

## Leakage prevention

The predictors are available before execution:

- exact Oracle key frequency and frequency share (Oracle evaluation mode)
- input row count and distinct-key statistics
- maximum and mean key frequency
- top-key shares and HHI
- strategy indicators and frequency/strategy interactions

Spark event-log measurements (CPU time, shuffle bytes, task duration, spill and imbalance) are merged into the training data for diagnostic and calibration profiles only. They are not used as pre-execution predictors.

## Evaluation

Leave-one-dataset-out (LODO) evaluation holds out all keys from one dataset in each fold. Report MAPE, Spearman rank correlation, per-key-group strategy accuracy and regret against the exhaustive best measured strategy.

## Interpretation limits

The current Oracle list contains 26 keys from Zipf 1.0, 1.5 and 2.0. It does not contain >1% keys for TPC-DS SF1 or Zipf 0.5. The 26 cases are not independent real-world datasets; they are three synthetic Zipf distributions.

The per-key benchmark filters to one key before joining and aggregating. It is an isolated-key microbenchmark, not a complete query with heavy and non-heavy keys or a multiway join.

The benchmark does not directly measure broadcast replication bytes as a separate metric. Therefore a replication-cost term and its ablation must not be claimed complete from this package alone.

The current implementation is a Python selector prototype, not a Spark Catalyst rule. The evaluator's Catalyst integration requirement remains separate unless the guide approves the alternative.

The `EXACT_FREQ_SPLIT_AGG` strategy is an exact-frequency split aggregation method; it is not a claim of full BPAG-R paper reproduction.
