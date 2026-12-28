#!/usr/bin/env bash
set -Eeuo pipefail

PACKAGE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$PACKAGE_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

RUN_ID="$(date -u +%Y%m%d_%H%M%S)"
OUTPUT_DIR="$PROJECT_ROOT/results/job_natural_skew_aggregation_v1/run_${RUN_ID}"
EVENT_DIR="$PROJECT_ROOT/logs/spark-events-local/job_natural_skew_aggregation_v1/run_${RUN_ID}"
mkdir -p "$OUTPUT_DIR" "$EVENT_DIR"

printf '%s\n' '========== BD-03 PACKAGE 7: JOB NATURAL-SKEW AGGREGATIONS =========='
printf 'Project root: %s\nPackage: %s\nOutput: %s\n' "$PROJECT_ROOT" "$PACKAGE_DIR" "$OUTPUT_DIR"
python3 --version

python3 -m unittest discover -s "$PACKAGE_DIR/tests" -p 'test_*.py' -v
python3 -m py_compile "$PACKAGE_DIR/scripts/package7_core.py" "$PACKAGE_DIR/scripts/job_natural_skew_pipeline.py"

if [[ -n "${SPARK_HOME:-}" && -x "$SPARK_HOME/bin/spark-submit" ]]; then
  SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"
elif [[ -x "$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit" ]]; then
  SPARK_SUBMIT="$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit"
elif command -v spark-submit >/dev/null 2>&1; then
  SPARK_SUBMIT="$(command -v spark-submit)"
else
  echo 'ERROR: spark-submit not found. Set SPARK_HOME or install Spark 3.5.7.' >&2
  exit 2
fi
printf 'Spark executable: %s\n' "$SPARK_SUBMIT"

EVENT_URI="$(python3 - "$EVENT_DIR" <<'PY'
import sys
from pathlib import Path
print(Path(sys.argv[1]).resolve().as_uri())
PY
)"

PYTHONPATH="$PACKAGE_DIR/scripts${PYTHONPATH:+:$PYTHONPATH}" \
"$SPARK_SUBMIT" \
  --master 'local[4]' \
  --driver-memory 2g \
  --conf "spark.sql.shuffle.partitions=36" \
  --conf "spark.default.parallelism=36" \
  --conf "spark.sql.adaptive.enabled=false" \
  --conf "spark.eventLog.enabled=true" \
  --conf "spark.eventLog.dir=$EVENT_URI" \
  "$PACKAGE_DIR/scripts/job_natural_skew_pipeline.py" \
  --project-root "$PROJECT_ROOT" \
  --output-dir "$OUTPUT_DIR" \
  --partitions 36 \
  --sample-ratio 0.15 \
  --top-fraction 0.01 \
  --salt-buckets 8 \
  --max-heavy-keys 5000 \
  --measured-runs 5

printf '\nPackage 7 completed. Results: %s\n' "$OUTPUT_DIR"
