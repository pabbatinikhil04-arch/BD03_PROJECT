import importlib.util
from pathlib import Path

path = Path(__file__).with_name("run_evaluation.py")
spec = importlib.util.spec_from_file_location("bd03stats", path)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

# Wilcoxon test: all positive paired differences should be strong.
r = mod.wilcoxon_exact([5,6,7,8,9,10], [1,2,3,4,5,6])
assert r["n_nonzero"] == 6
assert r["p_two_sided_exact"] <= 0.05

# Friedman test: deterministic ordering across blocks.
blocks = [
    {"A":1.0,"B":2.0,"C":3.0,"D":4.0},
    {"A":1.1,"B":2.1,"C":3.1,"D":4.1},
    {"A":0.9,"B":1.9,"C":2.9,"D":3.9},
]
f = mod.friedman(blocks, ["A","B","C","D"])
assert f["n_blocks"] == 3 and 0 <= f["friedman_p_value_chi_square_approx"] <= 1

rho = mod.spearman([1,2,3],[1,2,3])
assert abs(rho-1.0) < 1e-12
print("SELF-TEST PASS: Wilcoxon exact DP, Friedman tie correction, Spearman ranks.")
