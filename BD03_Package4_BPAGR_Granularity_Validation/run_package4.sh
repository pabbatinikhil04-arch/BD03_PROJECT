#!/usr/bin/env bash
set -euo pipefail

PACKAGE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$PACKAGE_DIR/.." && pwd)"
RUN_ID="$(date +%Y%m%d_%H%M%S)"
OUTPUT_DIR="$PROJECT_ROOT/results/bpag_r_granularity_validation_v1/run_${RUN_ID}"
EVENT_DIR="$PROJECT_ROOT/logs/spark-events-local/bpag_r_granularity_validation_v1"
mkdir -p "$OUTPUT_DIR" "$EVENT_DIR"

cd "$PROJECT_ROOT"
echo "========== BD-03 PACKAGE 4: BPAG-R GRANULARITY VALIDATION =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Python: $(python3 --version)"
echo "Output: $OUTPUT_DIR"

export PYTHONPATH="$PACKAGE_DIR/scripts${PYTHONPATH:+:$PYTHONPATH}"
python3 -m unittest discover -s "$PACKAGE_DIR/scripts" -p 'test_package4.py' -v

SPARK_SUBMIT="${SPARK_SUBMIT:-}"
if [[ -z "$SPARK_SUBMIT" ]]; then
  SPARK_SUBMIT="$(command -v spark-submit || true)"
fi
if [[ -z "$SPARK_SUBMIT" && -x "$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit" ]]; then
  SPARK_SUBMIT="$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit"
fi
if [[ -z "$SPARK_SUBMIT" || ! -x "$SPARK_SUBMIT" ]]; then
  echo "ERROR: spark-submit not found. Set SPARK_SUBMIT to your Spark 3.5.7 spark-submit path."
  exit 2
fi

echo "Spark executable: $SPARK_SUBMIT"
"$SPARK_SUBMIT" \
  --master 'local[4]' \
  --driver-memory 2g \
  --conf spark.eventLog.enabled=true \
  --conf "spark.eventLog.dir=file://$EVENT_DIR" \
  --conf spark.sql.shuffle.partitions=36 \
  "$PACKAGE_DIR/scripts/package4_pipeline.py" \
  --project-root "$PROJECT_ROOT" \
  --output "$OUTPUT_DIR" \
  --rows 100000 \
  --keys 2000 \
  --cores 36 \
  --sample-ratio 0.15 \
  --measured-runs 5

 echo "Package 4 completed. Read: $OUTPUT_DIR/package4_summary.json"
