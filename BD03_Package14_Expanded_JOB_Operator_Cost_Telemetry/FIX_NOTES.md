# Package 14 fixed build notes

The previous build stopped because it called `SparkContext.clearJobGroup()`, which is not available in PySpark 3.5.7.

The corrected build calls `setLocalProperty(key, None)` for each of the three properties set by `setJobGroup()`: `spark.jobGroup.id`, `spark.job.description`, and `spark.job.interruptOnCancel`. This prevents the following action from inheriting the prior action's job-group metadata while using the supported SparkContext API.

The telemetry extraction, workload generation, strategy logic, run counts, and correctness logic are unchanged. A new unit test verifies that all three properties are reset.
