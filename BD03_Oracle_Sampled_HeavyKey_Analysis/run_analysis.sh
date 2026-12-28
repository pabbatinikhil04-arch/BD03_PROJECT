#!/usr/bin/env bash
set -euo pipefail
ROOT="/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
cd "$ROOT"
PKG="$ROOT/BD03_Oracle_Sampled_HeavyKey_Analysis"
echo "========== BD-03 ORACLE VS SAMPLED HEAVY-KEY ANALYSIS =========="
echo "Project root: $ROOT"
python3 --version
python3 -m py_compile "$PKG/scripts/compare_oracle_sampled.py"
python3 "$PKG/scripts/compare_oracle_sampled.py"
echo
echo "Output: $ROOT/results/oracle_sampled_v1"
echo "Read oracle_vs_sampled_report.txt before running sampled-key Spark benchmarks."
