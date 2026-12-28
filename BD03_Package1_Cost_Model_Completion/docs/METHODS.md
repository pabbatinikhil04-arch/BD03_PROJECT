# Methods and evaluation notes

## Experimental unit

A row is one `(dataset, heavy key, strategy)` median from five measured runs. The LODO fold holds out an entire dataset, rather than randomly splitting repeated runs. With the current inputs this produces three folds.

## Predictors

The package uses only pre-execution values: estimated key frequency (Oracle exact or sampled estimate, depending on campaign), frequency share, dataset rows, distinct-key count, HHI, top-key share, Parquet sizes, configured partition/salt counts, and declared strategy-topology proxy calculations.

The sampled campaign uses `estimated_frequency` from the sampled summary. It does not use `exact_key_validation_only` or other exact frequency fields as model inputs.

## Proxy cost components

The four components are deliberately marked as estimates:

- Shuffle: estimated key input bytes multiplied by a plan-topology factor.
- CPU: estimated frequency multiplied by a plan-operation factor.
- Replication: customer dimension Parquet bytes multiplied by the configured executor-copy assumption, only for Broadcast.
- Imbalance: heavy-key frequency divided by average partition capacity, adjusted by the configured strategy parallelism (salt buckets or estimated split count).

These are interpretable proxies to support pre-execution model calibration; they are not literal Spark task measurements. The event-derived metrics are exported separately and are not used in the predictor matrix.

## Prediction target and model

The target is median end-to-end time of the isolated-key join-plus-aggregation benchmark, in seconds. A Ridge regression is fitted on log runtime using training datasets only. Features are standardized from the training fold. The same fixed Ridge alpha is used in every fold. No random run-level train/test split is used.

## Metrics

- MAPE: mean absolute percentage error over held-out strategy observations.
- Spearman: rank correlation between actual and predicted strategy runtimes across held-out observations.
- Selector accuracy: fraction of key groups for which the lowest predicted cost matches the exhaustive best measured strategy.
- Regret: `(chosen actual median / exhaustive best actual median - 1) * 100`.
- Within-10% regret: share of key groups with regret no greater than 10%.

## Interpretation limits

The current sample is three synthetic Zipf distributions and 26 selected heavy keys. LODO is a useful initial holdout but is not external validation. The model cannot establish universal performance, multi-node behaviour or full-query performance. More independent JOB/TPC-DS workloads and scales are required.
