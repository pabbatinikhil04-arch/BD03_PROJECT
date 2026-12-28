# Package 23 scope and method

## Why this package exists

Package 22's model reached the per-strategy MAPE threshold but failed the Spearman and selector decision thresholds. The global training-only baseline performed better in the observed sample. Package 23 does not tune against held-out labels or hide these results. It adds inferential comparisons across the actual Package14 five-strategy SQL matrix and validates the Spark 3.5 JVM optimizer-rule integration point.

## Unit of analysis

A block is one of 18 Package14 workload instances. Within each block, five strategy medians are matched. Each median summarizes five measured Spark actions after one warmup. The 90-row matrix is complete only if all strategies are present and correctness passes.

## Statistical procedures

For each workload, strategy runtimes are ranked (1 = fastest; average ranks for ties). The Friedman statistic includes a tie correction and uses a chi-square approximation with four degrees of freedom.

For each of the ten strategy pairs, the paired difference is computed from per-workload medians. A two-sided exact signed-rank sign-flip distribution is computed by subset-sum dynamic programming after removing exact-zero differences; average ranks for tied absolute differences are represented in doubled integer units. The ten p-values receive Holm step-down adjustment. The rank-biserial effect reports direction and magnitude; positive A-minus-B means A tends to be slower.

Nemenyi comparison is reported as a conventional critical-difference screen with q=2.728 for k=5 at alpha=.05. It is not an exact p-value and should be read descriptively alongside the Friedman result and Holm-adjusted paired tests.

## Catalyst hook

The extension implements SparkSessionExtensions provider registration and injects a no-op optimizer Rule. It counts logical Join/Aggregate nodes through the Catalyst plan tree and returns the same plan instance. This tests the extension mechanism and JVM class loading only. Actual strategy substitution would require additional physical-planner / exchange integration and semantic correctness work.

## Limitations

- Only the existing 18 bounded single-node JOB workload instances are used for the strategy statistics.
- The Friedman p-value is asymptotic; exact paired signed-rank p-values are conditional on observed absolute differences.
- Nemenyi output is a critical-difference approximation, not multiplicity-adjusted p-values.
- Package14 medians have five repeats but this inferential analysis treats workload as the block and not each timing as an independent sample.
- The Catalyst scale probe is synthetic and local[4], not multi-node or full TPC-DS/JOB scale.
- No production selector or BPAG-R SQL partitioner is delivered by this package.
