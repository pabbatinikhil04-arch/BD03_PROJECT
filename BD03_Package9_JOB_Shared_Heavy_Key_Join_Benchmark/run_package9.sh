#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PACKAGE_DIR="$PROJECT_ROOT/BD03_Package9_JOB_Shared_Heavy_Key_Join_Benchmark"
cd "$PROJECT_ROOT"
PYTHON_BIN="${PYTHON_BIN:-python3}"
STAMP="$(date -u +%Y%m%d_%H%M%S)"
OUT="$PROJECT_ROOT/results/job_shared_heavy_key_join_v1/run_$STAMP"
EVENT_DIR="$PROJECT_ROOT/logs/spark-events-local/job_shared_heavy_key_join_v1/run_$STAMP"
mkdir -p "$OUT" "$EVENT_DIR"
echo "========== BD-03 PACKAGE 9: JOB SHARED HEAVY-KEY JOIN =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Python: $($PYTHON_BIN --version 2>&1)"
echo "Output: $OUT"
export PYTHONPATH="$PACKAGE_DIR/scripts${PYTHONPATH:+:$PYTHONPATH}"
"$PYTHON_BIN" -m unittest discover -s "$PACKAGE_DIR/tests" -v
SPARK_SUBMIT="${SPARK_SUBMIT:-$(command -v spark-submit || true)}"
if [[ -z "$SPARK_SUBMIT" ]]; then
  for candidate in "$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit" "$HOME/spark-3.5.6-bin-hadoop3/bin/spark-submit"; do
    if [[ -x "$candidate" ]]; then SPARK_SUBMIT="$candidate"; break; fi
  done
fi
if [[ -z "$SPARK_SUBMIT" || ! -x "$SPARK_SUBMIT" ]]; then
  echo "ERROR: spark-submit not found. Set SPARK_SUBMIT to the Spark 3.5 spark-submit executable." >&2
  exit 2
fi
echo "Spark executable: $SPARK_SUBMIT"
export BD03_PROJECT_ROOT="$PROJECT_ROOT"
export BD03_PACKAGE9_OUT="$OUT"
export BD03_PACKAGE9_EVENT_DIR="$EVENT_DIR"
export BD03_PACKAGE9_ROW_CAP="${BD03_PACKAGE9_ROW_CAP:-1000000}"
export BD03_PACKAGE9_PARTITIONS="${BD03_PACKAGE9_PARTITIONS:-36}"
export BD03_PACKAGE9_SALT_BUCKETS="${BD03_PACKAGE9_SALT_BUCKETS:-8}"
"$SPARK_SUBMIT" --master local[4] --driver-memory 2g "$PACKAGE_DIR/scripts/job_join_pipeline.py"
