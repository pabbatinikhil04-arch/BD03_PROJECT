# Experiment Notes

## Why this package follows Package 16
Package 16 exposed a structural constraint: every `movie_id` maps to one partition, so the heaviest key establishes a hard lower bound on partition load. Package 17 tests a different treatment: divide rows for selected hot keys across salts and replicate only their matching rows on the other join side.

## Semantics
For a hot key `k`, each left row receives one salt in `[0, S)`. Each right row for `k` is expanded to all `S` salts. Therefore every original left/right pair matches exactly once. For a non-hot key, both sides use only salt zero. This preserves inner-join multiplicity while enabling parallel work for hot keys.

## Detection is deliberately oracle-based
The hot-key list is chosen from exact left-side per-key frequencies for this mechanism test. A production selector must replace this with a safe sampled/pre-execution estimate and include the cost of detection and right-side replication.

## Cost to inspect
Compare speedups with both DEFAULT and AQE. Selective salting may reduce skew but adds hash/row-id computation, replication, and shuffle work. A faster result is not guaranteed, especially on small bounded data.
