#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PACKAGE_DIR="$PROJECT_ROOT/BD03_Package8_JOB_Join_Key_Overlap_Audit"
SCRIPT="$PACKAGE_DIR/scripts/package8_job_join_overlap.py"

cd "$PROJECT_ROOT"
echo "========== BD-03 PACKAGE 8: JOB JOIN-KEY OVERLAP AUDIT =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
python3 --version
python3 -m unittest discover -s "$PACKAGE_DIR/tests" -p 'test_*.py' -v

SPARK_SUBMIT="${SPARK_SUBMIT:-}"
if [[ -z "$SPARK_SUBMIT" ]]; then
  if command -v spark-submit >/dev/null 2>&1; then
    SPARK_SUBMIT="$(command -v spark-submit)"
  elif [[ -x "$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit" ]]; then
    SPARK_SUBMIT="$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit"
  else
    echo "ERROR: spark-submit not found. Install/configure Spark 3.5.7 or set SPARK_SUBMIT." >&2
    exit 2
  fi
fi

echo "Spark executable: $SPARK_SUBMIT"
"$SPARK_SUBMIT" \
  --master 'local[4]' \
  --driver-memory 2g \
  --conf spark.sql.shuffle.partitions="${BD03_SHUFFLE_PARTITIONS:-36}" \
  --conf spark.ui.enabled=false \
  "$SCRIPT"
