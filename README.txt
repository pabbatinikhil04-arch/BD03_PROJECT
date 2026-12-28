BPAG-R Algorithm 3 and Algorithm 4 correction package

Copy/extract the contents of this package into the BD03 project root, preserving
its folder structure. Then run:

  python3 apply_bpag_r_algorithms_3_4_fix.py
  python3 -m pytest -q scripts/bpag_r/test_bpag_r_algorithms_3_4.py

The apply script creates a backup (if absent) and preserves the existing
MurmurHash3, sampling, frequency-estimation, and partition-count functions.
It replaces Algorithm 3, Algorithm 4, and build_partition_plan only.

After these tests pass, run the Spark integration and aggregation-correctness
validation commands supplied in the accompanying instructions.
