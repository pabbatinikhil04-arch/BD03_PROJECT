# Package 16 design notes

- Workload weights use per-movie row-count products for the actual tables in each JOB join template.
- Exact weights are reserved for evaluation and for the oracle diagnostic policy.
- Sampled policies build their plans only from Algorithm 1/2 sampled frequency estimates. Exact join-work weights are used only to score the produced assignments after planning.
- Unseen sample keys use deterministic MurmurHash3 fallback, and fallback counts are surfaced.
- All plans use the same fixed partition count (36). Equation 11 output is recorded but not applied, avoiding a confound between partition-count selection and routing assignment.
- This workload is highly bounded and has 8 selected movie IDs per expansion cohort. It can expose the per-key concentration floor but cannot establish general cluster performance.
