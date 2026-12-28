# Package 12 design notes

Package 11 reported three workload classes, 15 strategy observations, and no trained selector. Package 12 addresses the immediate sample-size limitation by adding three disjoint cardinality strata and six 3-way/4-way group-by query templates (up to 18 workload instances).

The candidate sample is deterministic: Spark orders the common movie-ID candidates by `xxhash64(movie_id, 20261226)` and collects at most 6,000 rows. Candidates are sorted by estimated four-way expansion and split into low/middle/high thirds. A greedy selector enforces per-ID and per-cohort cardinality caps. The cohort IDs do not overlap.

For a given `movie_id`, equality-join output cardinality is the product of its input row counts. For example, the four-way estimate is:

`cast_info_rows * movie_info_rows * movie_keyword_rows * movie_companies_rows`.

The 3-way company query instead uses:

`cast_info_rows * movie_info_rows * movie_companies_rows`.

This is a join-cardinality estimate for the exact `movie_id` equality join shape, not an estimate for unrelated predicates or arbitrary join orders.

Package 12 keeps all five Package 10 strategies for continuity. It adds no BPAG-R row because Package 3/4's RDD prototype is not a faithful Catalyst/JVM multiway join strategy and should not be silently represented as such.
