# Output reference

| File | Contents |
|---|---|
| `candidate_cardinality_estimates.csv` | Per-movie input frequencies and estimated 3/4-way row counts |
| `selected_safe_movie_ids.csv` | Bounded movie IDs used for the workload |
| `job_workload_runs.csv` | Warm-up and measured timings with job group IDs |
| `job_workload_correctness.csv` | Exact grouped-result validation and checksums |
| `job_workload_summary.csv` | Median and quartiles per workload |
| `job_aggregation_group_distributions.csv` | Group-key frequencies produced by each query |
| `3WAY_INFO_TYPE.sql` | 3-way SQL chain |
| `4WAY_KEYWORD.sql` | 4-way SQL chain grouped by keyword_id |
| `4WAY_COMPANY.sql` | 4-way SQL chain grouped by company_id |
| `physical_plans/` | Captured Spark physical plans |
| `job_workload_report.txt` | Human-readable report and limitations |
| `job_workload_manifest.json` | Configuration and run metadata |
| `job_natural_skew_profiles.csv` | Full-table group-by distribution metrics for info_type_id, keyword_id and company_id |
| `job_natural_skew_top_keys.csv` | Top 20 natural aggregation keys per table |
| `SHARED_HEAVY_KEY_KEYWORD_SELF_JOIN.sql` | Bounded self-join with the same high-frequency keyword_id on both sides |
