# BD-03 Package 8 — JOB Join-Key Overlap Audit

## Purpose
Audit whether the JOB/IMDB tables contain **the same heavy `movie_id` values on both sides** of each candidate pairwise join. This is a prerequisite for a defensible heavy-key join benchmark. It also estimates pairwise join cardinality from exact per-key frequencies without materializing the raw joins.

## Inputs
Reads the existing Parquet directories from:
`data/dataset/job-imdb/parquet_named/`

Required tables and columns:
- `cast_info(movie_id)`
- `movie_info(movie_id)`
- `movie_keyword(movie_id)`
- `movie_companies(movie_id)`

## What it computes
- Exact row counts and per-movie frequencies for each table.
- Approximate p95/p99 frequency cutoffs, maximum and median frequency.
- Exact shared movie_id count and estimated pairwise join rows (`sum(left_frequency * right_frequency)`) for all six table pairs.
- Count of keys heavy on both sides, plus a bounded top-candidate CSV.
- A row-cap screen for candidate keys; it does **not** execute/materialize raw joins.
- Spark event logs under the active project root.

## Run
From WSL Ubuntu:
```bash
cd "/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
bash BD03_Package8_JOB_Join_Key_Overlap_Audit/run_package8.sh
```

Optional environment variables:
- `BD03_JOIN_ROW_CAP` (default `1000000`): max estimated rows for a single-key candidate.
- `BD03_TOP_CANDIDATES` (default `1000`): max rows written to candidate CSV per pair.
- `BD03_SHUFFLE_PARTITIONS` (default `36`).

Outputs:
`results/job_join_key_overlap_audit_v1/run_<timestamp>/`

Key outputs:
- `table_frequency_profile.csv`
- `pairwise_join_overlap_summary.csv`
- `shared_heavy_key_candidates.csv`
- `top_pairwise_join_keys.csv`
- `package8_summary.json`

## Interpretation warning
A heavy key on both sides is necessary for a natural many-to-many heavy-key join, but does not alone prove the chosen query is representative. Join cardinality estimates are based on exact frequency products. This package deliberately avoids executing potentially explosive raw joins. If no shared heavy keys survive the row cap, report that finding; do not fabricate a heavy-key join or silently substitute a different key. Any synthetic skew injection or reduced-scope substitute requires guide approval.

This package is a profiling / cardinality-audit stage, not a mitigation implementation, Catalyst rule, or multi-node evaluation.
