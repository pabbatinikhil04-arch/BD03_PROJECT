#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(pwd)"
PACKAGE_DIR="$PROJECT_ROOT/BD03_Package3_BPAGR_Fidelity_Audit"
if [[ ! -f "$PACKAGE_DIR/run_package3.sh" ]]; then
  echo "ERROR: Run this script from the BD-03 PROJECT root:"
  echo "  /mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
  exit 2
fi

PYTHON_BIN="$(command -v python3 || true)"
if [[ -z "$PYTHON_BIN" ]]; then
  echo "ERROR: python3 is not available in WSL."
  exit 2
fi

RUN_ID="$(date +%Y%m%d_%H%M%S)"
OUT="$PROJECT_ROOT/results/bpag_r_fidelity_audit_v1/run_$RUN_ID"
mkdir -p "$OUT"

echo "========== BD-03 PACKAGE 3: BPAG-R FIDELITY AUDIT =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Python: $($PYTHON_BIN --version)"
echo "Output: $OUT"

cd "$PACKAGE_DIR"
PYTHONPATH="$PACKAGE_DIR" "$PYTHON_BIN" -m unittest discover -s tests -v
PYTHONPATH="$PACKAGE_DIR" "$PYTHON_BIN" scripts/run_bpag_r_smoke.py \
  --output "$OUT/python_smoke" --rows 100000 --distinct-keys 2000 --zipf-s 1.0 \
  --source-partitions 36 --target-partitions 36 --sample-ratio 0.15 --seed 42

SPARK_SUBMIT="$(command -v spark-submit || true)"
if [[ -z "$SPARK_SUBMIT" && -x "$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit" ]]; then
  SPARK_SUBMIT="$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit"
fi
if [[ -z "$SPARK_SUBMIT" ]]; then
  echo "ERROR: spark-submit not found. Expected Spark 3.5.7 in PATH or $HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit"
  exit 2
fi

echo "Spark executable: $SPARK_SUBMIT"
PYTHONPATH="$PACKAGE_DIR${PYTHONPATH:+:$PYTHONPATH}" "$SPARK_SUBMIT" --master 'local[4]' --driver-memory 2g \
  scripts/run_spark_rdd_benchmark.py --output "$OUT/spark_rdd" \
  --rows 100000 --distinct-keys 2000 --zipf-s 1.0 \
  --source-partitions 36 --target-partitions 36 --sample-ratio 0.15 --seed 42 --measured-runs 5

cat > "$OUT/RUN_STATUS.txt" <<EOF
PASS: BPAG-R core unit tests and synthetic partition-balance smoke test completed.
This is not a complete reproduction of the paper and does not implement a Spark JVM Partitioner patch or Catalyst rule.
Review paper_fidelity_audit.csv and docs/PAPER_FIDELITY.md before describing fidelity in the report.
EOF

echo "========== PACKAGE 3 COMPLETE =========="
echo "Output: $OUT"
echo "Key files:"
echo "  $OUT/bpag_r_smoke_summary.json"
echo "  $OUT/paper_fidelity_audit.csv"
echo "  $OUT/partition_balance_comparison.csv"
echo "  $OUT/key_partition_map.csv"
