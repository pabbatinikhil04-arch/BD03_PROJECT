# Output interpretation

- Per-seed precision = fraction of sampled candidate keys that belong to the exact Oracle heavy-key set.
- Per-seed recall = fraction of exact Oracle heavy keys recovered by the sampled selection.
- F1 = harmonic mean of precision and recall.
- The pooled summary pools true-positive, false-positive and false-negative counts across seeds. It is not the arithmetic mean of per-seed precision/recall.
- All selection uses sampled estimated frequency only; exact counts are validation/evaluation fields after candidate selection.
