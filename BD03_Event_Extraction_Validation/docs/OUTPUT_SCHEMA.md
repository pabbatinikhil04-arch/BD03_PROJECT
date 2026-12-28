# Output schema notes

`per_key_group_event_metrics.csv` is keyed by `job_group_id`, matching one row in `per_key_group_runs.csv`. The output contains warm-up and measured actions so they can be audited separately. Filter `run_type == MEASURED` for model calibration.

Metric definitions:

- `executor_run_time_ms`: sum of Spark task executor runtime for mapped successful tasks.
- `executor_cpu_time_ns`: sum of reported executor CPU nanoseconds.
- `shuffle_read_bytes`: sum of remote and local shuffle bytes read.
- `shuffle_write_bytes`: sum of shuffle bytes written.
- `shuffle_records_read` / `shuffle_records_written`: Spark shuffle record counters.
- `memory_bytes_spilled` / `disk_bytes_spilled`: task spill counters.
- `max_peak_execution_memory_bytes`: maximum task peak execution-memory counter, not a sum.
- `max_stage_max_median_ratio`: maximum, across mapped stages, of maximum task wall duration divided by median task wall duration in that stage.
- `successful_task_count`: number of retained successful tasks after retry/speculation deduplication.

The task aggregation is an event-derived operational profile, not a universal physical cost formula. Record the Spark version, local execution mode, partition configuration and timing boundaries in any report using the data.
