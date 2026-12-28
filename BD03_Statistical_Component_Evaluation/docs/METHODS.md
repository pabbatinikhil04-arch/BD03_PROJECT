# Methods and output interpretation

## Experimental blocks

A block is one `(dataset, key)` pair. For each block, each of four strategies has five measured runs. Per-strategy median elapsed time is the paired outcome.

## Wilcoxon signed-rank

For every strategy pair A/B, compute paired differences `time(A) - time(B)` across shared key blocks, discard exact zero differences, rank absolute differences with average ranks for ties, and compute a two-sided exact sign-permutation p-value. Holm correction is applied over the six pairwise tests within each campaign.

## Friedman and Nemenyi

Each key is a block and each strategy is a treatment. Friedman ranks the four strategy times within each key and applies tie correction. The Nemenyi critical difference uses q=3.633 for four strategies and q=3.314 for three strategies at the conventional 0.05 level; it is an approximate post-hoc screen.

## Cost-component profiles

Successful task metrics are reduced to medians per `(dataset, key, strategy)` across measured runs. Runtime comes from the strategy summary. The resulting file includes CPU time, shuffle read/write bytes and records, spill bytes, peak execution memory, task duration, stage imbalance, and task count when available.

These are post-execution observations. Correlations with elapsed time are descriptive only and are not pre-execution cost-model features.

## Cross-campaign comparison

Only NO_CHANGE_SHUFFLE, BROADCAST_JOIN, and SALTED_AGG_8 are compared as common named treatments. For each key, the sampled campaign's best among these three is checked against the Oracle campaign's best among the same three. Regret is computed using Oracle median times. This is descriptive because the campaigns were executed separately.

The Oracle `EXACT_FREQ_SPLIT_AGG` and sampled `SAMPLED_ESTIMATE_SPLIT_AGG` are reported separately; they are not the same algorithm.
