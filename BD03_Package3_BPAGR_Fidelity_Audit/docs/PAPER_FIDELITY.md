# BPAG paper fidelity notes

Base paper: Li Yang, Xiong Xiao, Xuedong Zhang, Zhechang Hu, and Zhuo Tang, “A Real-Time Partition Generation Mechanism for Data Skew Mitigation in Spark Computing Environment,” *Journal of Grid Computing* 21, article 62 (2023), DOI 10.1007/s10723-023-09700-y.

## Algorithm-level mapping

1. **Algorithm 1 — step-size sampling.** The source code samples each source partition independently, uses a randomized step and the acceptance condition `sigma1 + sigma2 >= 0.5`, and advances the cursor only after acceptance. A bounded fallback is included so a pathological random sequence cannot hang a run. The paper's random-step distribution is not fully specified in the extracted pseudocode, so the implementation makes its step range an explicit ratio-derived choice.
2. **Algorithm 2 — estimated distribution.** Frequencies are scaled by the sample ratio (`estimated_frequency = sampled_frequency / ratio`).
3. **Equation (11) — partition granularity.** The raw form is `Np = pc / gcd(Vmax, Ap)`, with `Ap = pc / Cluc`. Integer floor is used for `Ap`. The paper describes adjusting near-coprime values to raise the GCD threshold, but this package does not invent a replacement for the paper's underspecified adjustment procedure.
4. **Algorithm 3 — HWKP.** The top `n%` estimated keys are assigned using split remaining weights. The source pseudocode's tag/threshold semantics are not completely consistent in the extracted text; the implementation uses an explicit greedy remaining-capacity interpretation and labels it as paper-inspired.
5. **Algorithm 4 — LWKP.** Low-weight keys use MurmurHash3 x86_32, an explicit deterministic pseudo-random probe sequence, and a conflict-only lookup table `Tc`. A least-loaded fallback is used only if every partition exceeds the balance threshold.
6. **Algorithm 5 — routing.** Lookup order is `R` (high-weight keys), then `Tc` (previous collision decisions), then the hash fallback.

## Evaluation boundary

The synthetic partition comparison approximates the setup described with Zipf skew and 36 partitions, but it is not the authors' exact dataset, Spark 2.4.8 runtime, or original cluster. The package includes a PySpark RDD.partitionBy prototype, but is not a JVM Spark core patch. It is not a Catalyst rule. These distinctions must be retained in the report.

## References

Yang et al. (2023), DOI: https://doi.org/10.1007/s10723-023-09700-y

BD-03 instructions require four mitigation strategies, a cost model, a selector, Spark 3.5 calibration, a Catalyst rule, and evaluation against Oracle heavy keys. See the team's authoritative project instruction document before changing the required scope.
