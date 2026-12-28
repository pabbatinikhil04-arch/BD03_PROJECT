#!/usr/bin/env bash
set -euo pipefail

PACKAGE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$PACKAGE_DIR/.." && pwd)"
RUN_ID="$(date +%Y%m%d_%H%M%S)"
OUTPUT_DIR="$PROJECT_ROOT/results/skew_aware_aggregation_v1/run_${RUN_ID}"
mkdir -p "$OUTPUT_DIR"
cd "$PROJECT_ROOT"

export PYTHONPATH="$PACKAGE_DIR/scripts${PYTHONPATH:+:$PYTHONPATH}"
echo "========== BD-03 PACKAGE 5: SKEW-AWARE AGGREGATION VALIDATION =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Output: $OUTPUT_DIR"
echo "Python: $(python3 --version)"
python3 -m unittest discover -s "$PACKAGE_DIR/scripts" -p 'test_package5.py' -v

SPARK_SUBMIT="${SPARK_SUBMIT:-}"
if [[ -z "$SPARK_SUBMIT" ]]; then SPARK_SUBMIT="$(command -v spark-submit || true)"; fi
if [[ -z "$SPARK_SUBMIT" && -x "$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit" ]]; then
  SPARK_SUBMIT="$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit"
fi
if [[ -z "$SPARK_SUBMIT" || ! -x "$SPARK_SUBMIT" ]]; then
  echo "ERROR: spark-submit not found. Set SPARK_SUBMIT to your Spark 3.5.7 executable."
  exit 2
fi

echo "Spark executable: $SPARK_SUBMIT"
"$SPARK_SUBMIT" \
  --master 'local[4]' \
  --driver-memory 2g \
  --conf spark.sql.shuffle.partitions=36 \
  "$PACKAGE_DIR/scripts/package5_pipeline.py" \
  --project-root "$PROJECT_ROOT" \
  --output "$OUTPUT_DIR" \
  --rows 100000 \
  --keys 2000 \
  --partitions 36 \
  --sample-ratio 0.15 \
  --top-fraction 0.01 \
  --salt-buckets 8 \
  --measured-runs 5

echo "Package 5 finished. Summary: $OUTPUT_DIR/package5_summary.json"
