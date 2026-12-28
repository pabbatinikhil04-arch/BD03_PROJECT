#!/usr/bin/env python3
"""Small offline sanity checks for the Oracle/sampled comparison helpers."""
import math


def safe_percent(numerator, denominator):
    return (numerator / denominator - 1.0) * 100.0 if denominator else 0.0


def winner(rows, allowed):
    candidates = [(s, rows[s]) for s in allowed]
    return min(candidates, key=lambda x: x[1])


def main():
    assert abs(safe_percent(11, 10) - 10.0) < 1e-9
    assert safe_percent(10, 0) == 0.0
    assert winner({"A": 2.0, "B": 1.0}, ("A", "B"))[0] == "B"
    assert math.isfinite(1.0)
    print("SELF-TEST PASS: percentage deltas and winner selection.")


if __name__ == "__main__":
    main()
