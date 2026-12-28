#!/usr/bin/env python3
import math
import numpy as np
from run_package1 import ridge_fit, ridge_predict, average_ranks, spearman, quantile

# Rank correlation and tie handling.
assert average_ranks([1, 2, 2, 4]) == [1.0, 2.5, 2.5, 4.0]
assert abs(spearman([1, 2, 3], [2, 4, 6]) - 1.0) < 1e-10
assert math.isnan(spearman([1, 1, 1], [1, 2, 3]))

# Ridge fit/predict sanity.
x = [[1, 0], [2, 1], [3, 0], [4, 1], [5, 0], [6, 1]]
y = [math.log(1.0), math.log(1.2), math.log(1.4), math.log(1.6), math.log(1.8), math.log(2.0)]
model = ridge_fit(x, y, alpha=0.1)
pred = ridge_predict(model, x)
assert len(pred) == len(y)
assert all(float(v) > 0 and math.isfinite(float(v)) for v in pred)

assert abs(quantile([1, 2, 3, 4], 0.25) - 1.75) < 1e-12
assert abs(quantile([1, 2, 3, 4], 0.75) - 3.25) < 1e-12
print("SELF-TEST PASS: rank statistics, ridge model, predictions, and quantiles")
