# Methods and evaluator alignment

## Cardinality guard
For each selected movie_id `k`, let `c_k`, `i_k`, `w_k`, and `m_k` denote its row counts in cast_info, movie_info, movie_keyword, and movie_companies. With equality joins on movie_id and no further predicates:

- 3-way rows = `c_k * i_k * w_k`
- 4-way rows = `c_k * i_k * w_k * m_k`

The script enforces both per-key and total 4-way upper bounds before executing the joins.

## Workloads
The SQL outputs are grouped by naturally skewed columns discovered in earlier project profiling: `info_type_id`, `keyword_id`, and `company_id`. The 3-way and 4-way join chain uses the shared `movie_id` key.

## Correctness
Each workload is evaluated once using the selected bounded inputs and again using repartitioned versions of the same inputs. Grouped output rows are compared exactly and checked with a deterministic SHA-256 checksum. Every timed run is also checked against the reference checksum.

## Timing
One warm-up and five measured runs are recorded per workload. Input scanning, candidate discovery, and cache materialization are outside the measured boundary. Timing measures the join-plus-GROUP-BY action on materialized bounded inputs.

## Limitations
The current project profiling indicates movie_id is not strongly skewed in these tables. Report this as a shared join key rather than claiming strong natural join skew. The group-by columns provide the natural aggregation-skew cases. This single-machine benchmark is not evidence of multi-node performance.
