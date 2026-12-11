# BD-03 strategy selection and ablation study

The team must explain why it chose each mitigation and why other relevant approaches were left out. During the literature review, use comparable published work to identify alternatives. Assess all candidates against operator applicability, SQL correctness, memory, shuffle and replication cost, and the Spark 3.5 project scope.

Cover the role of each planned option. No change is the control. Salting spreads work from heavy keys where exact joins or aggregate merges can be preserved. Broadcast is feasible for supported joins if the small side fits worker memory. BPAG-style splitting represents the assigned base-paper approach. Treat Spark AQE as an existing baseline and document where its behavior overlaps the proposed options.

Benchmark the full selector against the individual feasible strategies and the required baselines. For the ablation, rerun the selector with one mitigation option disabled at a time while keeping the workload, data scale, skew level and cluster configuration fixed. Check identical query results and report the effects on stage time, shuffle bytes, maximum-to-median task time and agreement with the fastest measured choice. Compare outcomes by join or aggregation so that strategy suitability is visible.
