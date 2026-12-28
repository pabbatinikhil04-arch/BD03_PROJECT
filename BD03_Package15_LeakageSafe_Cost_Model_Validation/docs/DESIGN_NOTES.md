# Package 15 design notes

- Input source is the completed Package 14 run, not shell transcript parsing.
- Package 14 correctness, summary row counts, mapping audit rows and event validation checks are verified before model work begins.
- Runtime is the target only; it is not among the feature columns.
- Event-derived executor, shuffle, GC, spill, memory and I/O fields are excluded from every model. They are written to an independent telemetry diagnostic output.
- Grouped LOCO splits by expansion cohort. Each held-out cohort is absent from feature scaling and regression fitting.
- Separate per-strategy regression produces five runtime estimates per held-out workload; the selected strategy is the minimum predicted runtime.
- Results must be reported as workload-level with n=18 and only three cohort folds. Do not convert them to per-key accuracy or claim project target completion.
