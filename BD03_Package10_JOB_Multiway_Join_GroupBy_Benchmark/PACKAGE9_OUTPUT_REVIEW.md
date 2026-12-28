# Package 9 output review carried into Package 10

Package 9 completed 9 core tests, profiled all four JOB tables, found bounded shared rank-heavy keys for all six pairwise table combinations, ran six pairwise candidate joins, and reported six correctness validations with zero failures.

The execution log contains one invalid runtime: `cast_info × movie_info`, `SPARK_DEFAULT_JOIN`, measured run 3, `-1.235s`. A negative elapsed wall-clock duration is impossible as an execution duration. The Package 9 source calculates elapsed time as `datetime.now(timezone.utc).timestamp()` after minus before; system wall-clock corrections can move backwards. Package 10 rechecks the bounded pairwise candidates using `time.perf_counter()` and rejects nonpositive times.

The Package 9 experiment remains valid evidence of candidate selection and join correctness, but that negative timing observation must be excluded from runtime statistics. Other positive timings should also be rechecked before the final paper's tables.
