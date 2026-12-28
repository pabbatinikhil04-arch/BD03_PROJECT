#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PACKAGE_DIR="$SCRIPT_DIR"
PROJECT_ROOT="$(cd "$PACKAGE_DIR/.." && pwd)"
RUN_ID="$(date -u +%Y%m%d_%H%M%S)"
OUT="$PROJECT_ROOT/results/job_cost_telemetry_v1/run_$RUN_ID"
EVENT_DIR="$PROJECT_ROOT/logs/spark-events-local/job_cost_telemetry_v1/run_$RUN_ID"
export BD03_PROJECT_ROOT="$PROJECT_ROOT"
export BD03_PACKAGE14_OUT="$OUT"
export BD03_PACKAGE14_EVENT_DIR="$EVENT_DIR"
export PYTHONPATH="$PACKAGE_DIR/scripts:$PACKAGE_DIR${PYTHONPATH:+:$PYTHONPATH}"
mkdir -p "$OUT" "$EVENT_DIR"
echo '========== BD-03 PACKAGE 14: EXPANDED JOB OPERATOR COST TELEMETRY =========='
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Output: $OUT"
echo "Python: $(python3 --version)"
python3 -m unittest discover -s "$PACKAGE_DIR/tests" -p 'test_*.py' -v
python3 -m py_compile "$PACKAGE_DIR/scripts/package12_core.py" "$PACKAGE_DIR/scripts/package14_core.py" "$PACKAGE_DIR/scripts/job_cost_telemetry_pipeline.py"
SPARK_SUBMIT=""
if [[ -n "${SPARK_HOME:-}" && -x "$SPARK_HOME/bin/spark-submit" ]]; then SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"
elif command -v spark-submit >/dev/null 2>&1; then SPARK_SUBMIT="$(command -v spark-submit)"
else
  for candidate in "/home/$USER/spark-3.5.7-bin-hadoop3/bin/spark-submit" "/opt/spark/bin/spark-submit"; do
    if [[ -x "$candidate" ]]; then SPARK_SUBMIT="$candidate"; break; fi
  done
fi
if [[ -z "$SPARK_SUBMIT" ]]; then echo 'ERROR: spark-submit not found. Set SPARK_HOME or PATH.' >&2; exit 2; fi
echo "Spark executable: $SPARK_SUBMIT"
"$SPARK_SUBMIT" --master 'local[4]' --driver-memory 2g \
  --conf spark.sql.shuffle.partitions=36 --conf spark.default.parallelism=36 \
  --py-files "$PACKAGE_DIR/scripts/package12_core.py,$PACKAGE_DIR/scripts/package14_core.py" \
  "$PACKAGE_DIR/scripts/job_cost_telemetry_pipeline.py"
echo '========== PACKAGE 14 FINISHED =========='
echo "Output: $OUT"
echo "Report: $OUT/package14_report.txt"
