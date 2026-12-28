# 15-minute speaker notes

**Slide 1 (0:00–0:45):** Introduce BD-03 and the intended decision: choose a feasible mitigation for each heavy-key group, rather than applying one global rule.

**Slide 2 (0:45–2:00):** Explain why join fan-out depends on both sides: the output for key k is proportional to fL(k) × fR(k). Aggregation adds partial-state and merge costs.

**Slide 3 (2:00–3:00):** Describe the four mitigation actions and the required cost dimensions: shuffle, replication, compute/merge, imbalance and memory feasibility.

**Slide 4 (3:00–4:00):** Explain the three evidence families and the local Spark 3.5.7/Java 17 environment. Be explicit that this is single-node WSL evidence.

**Slide 5 (4:00–5:15):** Show the JOB multiway comparison. AQE had the best rank and was fastest in 16 of 18 earlier measured workloads. Do not generalize beyond the measured set.

**Slide 6 (5:15–6:30):** Show Package 21. Salting reduces max-to-mean logical pair load but increases estimated replication. Broadcast is idealized probe allocation and not a SQL timing result.

**Slide 7 (6:30–7:45):** Show Package 20. Mild skew is better balanced by BPAG-R; a dominant single key stays hot because the adapted mapping keeps one key at one destination.

**Slide 8 (7:45–9:15):** Show Package 22. MAPE passed, but runtime rank correlation and selector accuracy/regret thresholds did not. The learned selector is not evaluator-ready.

**Slide 9 (9:15–10:45):** Explain Friedman and Wilcoxon results. Use paired workload blocks, not independent repetition counts. Nemenyi is an approximate critical-difference screen.

**Slide 10 (10:45–12:15):** Show the Catalyst extension observation. It compiled and was invoked, but returned the logical plan unchanged. The physical plan had BroadcastHashJoin, HashAggregate and Exchange.

**Slide 11 (12:15–13:45):** Present the requirement-gate table: selector, Catalyst strategy rewrite, faithful BPAG and cluster-scale testing remain incomplete.

**Slide 12 (13:45–15:00):** Close with the main result and next steps: per-key oracle dataset, broader calibration, real Spark SQL partitioner/strategy rewrite and multi-node evaluation.
