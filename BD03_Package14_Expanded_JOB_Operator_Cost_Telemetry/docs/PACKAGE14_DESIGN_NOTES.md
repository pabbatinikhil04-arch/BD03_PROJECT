# Package 14 design notes

- Every benchmark action receives `spark.jobGroup.id = BD03P14|workload|strategy|run_type|run_number` before the action is triggered.
- Spark event logging is enabled with compression and rolling disabled so the standard-library JSONL parser can read the completed event log.
- JobStart events map job-group IDs to job IDs and stage IDs. Successful TaskEnd events are mapped through those stage IDs and deduplicated by group/stage/stage-attempt/partition to avoid counting speculative successful attempts twice.
- A stage mapped to multiple job groups is marked ambiguous; its task metrics are not silently assigned.
- An action with no mapped job group or no successful task metrics is marked as a mapping failure. The package emits a partial status instead of writing zeros as if they were measured values.
- Executor CPU nanoseconds and shuffle-write nanoseconds are converted to milliseconds. Shuffle read bytes are local plus remote bytes. Executor run time and JVM GC are in milliseconds in Spark event logs.
- `strategy_cost_component_profiles.csv` contains medians across measured actions only; the warmup remains in the action-level event metrics but is not mixed into medians.
- The action-level records are joined by exact job-group ID, not approximate timestamps.

- Job-group cleanup uses SparkContext.setLocalProperty(key, None) for spark.jobGroup.id, spark.job.description and spark.job.interruptOnCancel. Spark 3.5 PySpark has no clearJobGroup() method.
