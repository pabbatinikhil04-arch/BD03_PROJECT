# Package 8 findings carried into Package 9

Package 8 found zero shared keys at the strict p99 frequency cutoffs on both sides of the six movie_id table pairs. It also found the maximum single-key pairwise join estimate was 568,764 rows, below the 1,000,000 per-key cap.

Package 9 keeps that conclusion intact and adds a separately named sensitivity analysis: top 1%, 2%, and 5% of movie_id keys by frequency rank on each side. A candidate must be in the selected rank set on both sides and must pass the same cardinality cap. The benchmark runs only after an exact recount confirms the candidate frequencies and predicted join size.
