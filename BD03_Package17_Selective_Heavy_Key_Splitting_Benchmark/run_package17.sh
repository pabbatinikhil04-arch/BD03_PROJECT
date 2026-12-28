#!/usr/bin/env bash
set -euo pipefail
ROOT="$(pwd)"
PKG="$ROOT/BD03_Package17_Selective_Heavy_Key_Splitting_Benchmark"
if [[ ! -d "$PKG" ]]; then
  echo "ERROR: Run from the BD-03 PROJECT root. Missing: $PKG" >&2
  exit 2
fi
export PYTHONPATH="$PKG/scripts${PYTHONPATH:+:$PYTHONPATH}"
PYTHON_BIN="${PYTHON_BIN:-python3}"
SPARK_HOME="${SPARK_HOME:-$HOME/spark-3.5.7-bin-hadoop3}"
SPARK_SUBMIT="${SPARK_SUBMIT:-$SPARK_HOME/bin/spark-submit}"
if [[ ! -x "$SPARK_SUBMIT" ]]; then
  if command -v spark-submit >/dev/null 2>&1; then SPARK_SUBMIT="$(command -v spark-submit)"; else
    echo "ERROR: spark-submit not found. Set SPARK_HOME or SPARK_SUBMIT." >&2; exit 2
  fi
fi

echo "========== BD-03 PACKAGE 17: SELECTIVE HEAVY-KEY JOIN SPLITTING =========="
"$PYTHON_BIN" -m unittest discover -s "$PKG/tests" -p 'test_*.py' -v
"$SPARK_SUBMIT" --master local[4] --driver-memory 2g "$PKG/scripts/package17_pipeline.py"
