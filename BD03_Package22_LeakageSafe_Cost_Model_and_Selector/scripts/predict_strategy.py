#!/usr/bin/env python3
"""Apply the final Package22 workload-level model to one JSON feature record."""
from __future__ import annotations
import argparse, json
from pathlib import Path
from package22_core import make_features, predict_ridge


def main():
    ap = argparse.ArgumentParser(description="Predict candidate strategy runtime for a JOB-like workload")
    ap.add_argument("--model", required=True, help="Path to strategy_model_bundle.json")
    ap.add_argument("--input", required=True, help="JSON containing raw pre-execution workload features")
    args = ap.parse_args()
    model = json.loads(Path(args.model).read_text(encoding="utf-8"))
    raw = json.loads(Path(args.input).read_text(encoding="utf-8"))
    feat = make_features(raw)
    rows = []
    out_of_domain = []
    for strategy, m in model["strategies"].items():
        pred = predict_ridge(m, feat)
        rows.append({"strategy": strategy, "predicted_median_runtime_seconds": pred})
        for k, v in feat.items():
            lo, hi = m["training_feature_ranges"][k]
            if v < lo or v > hi: out_of_domain.append(k)
    rows.sort(key=lambda r: r["predicted_median_runtime_seconds"])
    print(json.dumps({"selected_strategy": rows[0]["strategy"], "predictions": rows,
        "out_of_domain_features": sorted(set(out_of_domain)),
        "warning": "Workload-level research prototype only; predictions are not per-key decisions or a runtime guarantee."}, indent=2))

if __name__ == "__main__": main()
