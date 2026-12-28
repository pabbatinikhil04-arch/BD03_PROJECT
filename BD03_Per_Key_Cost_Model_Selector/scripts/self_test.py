#!/usr/bin/env python3
"""Offline checks for core model math and ranking utilities."""
import importlib.util
from pathlib import Path
import math
import numpy as np

script = Path(__file__).with_name("build_per_key_cost_model.py")
spec = importlib.util.spec_from_file_location("bd03_cost_model", script)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

assert module.spearman([1, 2, 3], [10, 20, 30]) > 0.999
assert module.spearman([1, 2, 3], [30, 20, 10]) < -0.999

x = [
    [0.0, 0.0], [1.0, 0.0], [0.0, 1.0], [1.0, 1.0],
    [2.0, 1.0], [1.0, 2.0], [2.0, 2.0], [3.0, 1.0],
]
y = [0.2, 0.25, 0.3, 0.35, 0.45, 0.5, 0.6, 0.65]
model = module.fit_ridge(x, y)
pred = module.predict_seconds(model, x)
assert len(pred) == len(y)
assert all(math.isfinite(float(v)) and float(v) > 0 for v in pred)

oracle = {
    "input_rows": "1000000",
    "exact_frequency": "50000",
    "frequency_share": "0.05",
}
skew = {
    "distinct_keys": "10000",
    "max_frequency": "50000",
    "mean_frequency": "100",
    "median_frequency": "70",
    "top1_share": "0.05",
    "top10_share": "0.2",
    "hhi": "0.003",
}
features = module.make_features(oracle, skew, "BROADCAST_JOIN")
assert set(features) == set(module.BASE_FEATURES)
assert features["strategy_broadcast"] == 1.0
assert features["strategy_salting"] == 0.0
assert features["strategy_split"] == 0.0

print("SELF-TEST PASS: rank correlation, ridge fit/predict, and pre-execution features.")
