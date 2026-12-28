#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PACKAGE_DIR="$SCRIPT_DIR"
PROJECT_ROOT="$(cd "$PACKAGE_DIR/.." && pwd)"
RUN_ID="$(date -u +%Y%m%d_%H%M%S)"
OUT="$PROJECT_ROOT/results/job_multiway_groupby_v1/run_$RUN_ID"
EVENT_DIR="$PROJECT_ROOT/logs/spark-events-local/job_multiway_groupby_v1/run_$RUN_ID"

export BD03_PROJECT_ROOT="$PROJECT_ROOT"
export BD03_PACKAGE10_OUT="$OUT"
export BD03_PACKAGE10_EVENT_DIR="$EVENT_DIR"
# Put this package's standalone modules first. This avoids collisions with the
# project's separate top-level `scripts` directory.
export PYTHONPATH="$PACKAGE_DIR/scripts:$PACKAGE_DIR${PYTHONPATH:+:$PYTHONPATH}"

mkdir -p "$OUT" "$EVENT_DIR"

# Run from the package directory so relative test discovery and any helper
# imports are independent of the caller's current working directory.
cd "$PACKAGE_DIR"

printf '%s\n' '========== BD-03 PACKAGE 10: JOB MULTIWAY JOIN + GROUP BY =========='
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Output: $OUT"
echo "Python: $(python3 --version)"

python3 -m unittest discover -s "$PACKAGE_DIR/tests" -p 'test_*.py' -v
python3 -m py_compile "$PACKAGE_DIR/scripts/package10_core.py" "$PACKAGE_DIR/scripts/job_multiway_pipeline.py"

SPARK_SUBMIT=""
if [[ -n "${SPARK_HOME:-}" && -x "$SPARK_HOME/bin/spark-submit" ]]; then
  SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"
elif command -v spark-submit >/dev/null 2>&1; then
  SPARK_SUBMIT="$(command -v spark-submit)"
else
  for candidate in "/home/$USER/spark-3.5.7-bin-hadoop3/bin/spark-submit" "/opt/spark/bin/spark-submit"; do
    if [[ -x "$candidate" ]]; then SPARK_SUBMIT="$candidate"; break; fi
  done
fi

if [[ -z "$SPARK_SUBMIT" ]]; then
  echo "ERROR: spark-submit not found. Set SPARK_HOME or add spark-submit to PATH." >&2
  exit 2
fi

echo "Spark executable: $SPARK_SUBMIT"
"$SPARK_SUBMIT" \
  --master 'local[4]' \
  --driver-memory 2g \
  --conf spark.sql.shuffle.partitions=36 \
  --conf spark.default.parallelism=36 \
  --py-files "$PACKAGE_DIR/scripts/package10_core.py" \
  "$PACKAGE_DIR/scripts/job_multiway_pipeline.py"

echo "========== PACKAGE 10 COMPLETE =========="
echo "Output: $OUT"
echo "Report: $OUT/package10_report.txt"
