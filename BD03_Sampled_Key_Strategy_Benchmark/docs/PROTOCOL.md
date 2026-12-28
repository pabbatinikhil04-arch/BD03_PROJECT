# Sampled-key benchmark protocol

- Primary sampling rate: 15%.
- Fixed sampling seed: 42 (predeclared for reproducibility; not selected by benchmark runtime).
- Datasets: zipf-1.0, zipf-1.5, zipf-2.0.
- Four strategies: No Change, explicit Broadcast, Salting with 8 buckets, and sampled-estimate split aggregation.
- Each candidate/strategy: one warm-up and five measured runs.
- Candidate selection comes only from the sampled estimated-frequency candidate lists.
- `exact_frequency` is used only to confirm that the filtered sales subset contains the recorded count; it is not used to select keys or determine split count.
- The split count for `SAMPLED_ESTIMATE_SPLIT_AGG` is computed from `estimated_frequency` and the global target partition load.
- The workload is an isolated heavy-key join/aggregation microbenchmark. The filter and cache materialization are outside the timing interval. This is not a full-query or multiway-join performance claim.
- Oracle precision/recall is reported as post-selection coverage evaluation.

The 3% sample remains the lower-cost sensitivity case in the already completed detection analysis. It is not benchmarked in this package because its pooled recall was lower for Zipf-1.0 (0.925), whereas the 15% pooled summaries reached 1.0 for the three evaluated distributions. Keep the 3% result in the report as the sampling sensitivity result.
