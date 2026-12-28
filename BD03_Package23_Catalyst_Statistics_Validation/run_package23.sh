#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="${BD03_PROJECT_ROOT:-$(pwd)}"
PACKAGE_DIR="$PROJECT_ROOT/BD03_Package23_Catalyst_Statistics_Validation"
if [[ ! -d "$PACKAGE_DIR/scripts" ]]; then echo "Package folder not found: $PACKAGE_DIR" >&2; exit 2; fi

if [[ -n "${BD03_PYTHON:-}" ]]; then PYTHON_BIN="$BD03_PYTHON"
elif command -v python3 >/dev/null 2>&1; then PYTHON_BIN="$(command -v python3)"
elif command -v python >/dev/null 2>&1; then PYTHON_BIN="$(command -v python)"
else echo "Python 3 not found." >&2; exit 127; fi
if [[ ! -x "$PYTHON_BIN" ]]; then echo "Python interpreter not executable: $PYTHON_BIN" >&2; exit 127; fi

if [[ -z "${SPARK_HOME:-}" ]]; then
  if command -v spark-submit >/dev/null 2>&1; then SPARK_SUBMIT="$(command -v spark-submit)"; SPARK_HOME="$(cd "$(dirname "$SPARK_SUBMIT")/.." && pwd)"
  elif [[ -x "$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit" ]]; then SPARK_HOME="$HOME/spark-3.5.7-bin-hadoop3"; SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"
  else echo "Spark 3.5.x not found. Set SPARK_HOME." >&2; exit 2; fi
else SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"; fi
if [[ ! -x "$SPARK_SUBMIT" ]]; then echo "spark-submit not executable: $SPARK_SUBMIT" >&2; exit 2; fi

P14_ROOT="$PROJECT_ROOT/results/job_cost_telemetry_v1"
P22_ROOT="$PROJECT_ROOT/results/package22_cost_model_selector_v1"
if [[ -z "${BD03_PACKAGE23_PACKAGE14_INPUT:-}" ]]; then
  P14_INPUT="$(find "$P14_ROOT" -mindepth 1 -maxdepth 1 -type d -name 'run_*' 2>/dev/null | sort | tail -n 1)"
else P14_INPUT="$BD03_PACKAGE23_PACKAGE14_INPUT"; fi
if [[ -z "${BD03_PACKAGE23_PACKAGE22_INPUT:-}" ]]; then
  P22_INPUT="$(find "$P22_ROOT" -mindepth 1 -maxdepth 1 -type d -name 'run_*' 2>/dev/null | sort | tail -n 1)"
else P22_INPUT="$BD03_PACKAGE23_PACKAGE22_INPUT"; fi
if [[ -z "$P14_INPUT" || ! -d "$P14_INPUT" ]]; then echo "Package14 run not found under $P14_ROOT" >&2; exit 2; fi
if [[ -z "$P22_INPUT" || ! -d "$P22_INPUT" ]]; then echo "Package22 run not found under $P22_ROOT" >&2; exit 2; fi

export BD03_PROJECT_ROOT="$PROJECT_ROOT"
export PYTHONPATH="$PACKAGE_DIR/scripts${PYTHONPATH:+:$PYTHONPATH}"
export PYSPARK_PYTHON="$PYTHON_BIN"
STAMP="$(date -u +%Y%m%d_%H%M%S)"
OUT="$PROJECT_ROOT/results/package23_catalyst_statistics_v1/run_$STAMP"
echo "Python interpreter: $PYTHON_BIN"
"$PYTHON_BIN" --version
echo "Spark submit: $SPARK_SUBMIT"
echo "SPARK_HOME: $SPARK_HOME"
echo "Package14 input: $P14_INPUT"
echo "Package22 input: $P22_INPUT"
echo "Output: $OUT"
echo "========== BD-03 PACKAGE 23: CATALYST + STATISTICAL VALIDATION =========="

"$PYTHON_BIN" -m unittest discover -s "$PACKAGE_DIR/tests" -p 'test_*.py' -v
"$PYTHON_BIN" -m py_compile "$PACKAGE_DIR/scripts/package23_core.py" "$PACKAGE_DIR/scripts/package23_statistics.py" "$PACKAGE_DIR/scripts/package23_catalyst_probe.py"
"$PYTHON_BIN" "$PACKAGE_DIR/scripts/package23_statistics.py" --package14 "$P14_INPUT" --package22 "$P22_INPUT" --output "$OUT"

SPARK_HOME="$SPARK_HOME" bash "$PACKAGE_DIR/scripts/build_catalyst_jar.sh"
JAR="$PACKAGE_DIR/build/bd03-catalyst-diagnostics.jar"
"$SPARK_SUBMIT" --master 'local[4]' --driver-memory 2g --jars "$JAR" \
  --conf 'spark.sql.extensions=bd03.catalyst.BD03DiagnosticsExtension' \
  --conf 'spark.sql.shuffle.partitions=36' \
  --conf 'spark.sql.adaptive.enabled=false' \
  "$PACKAGE_DIR/scripts/package23_catalyst_probe.py" --output "$OUT"

echo "========== PACKAGE 23 COMPLETE =========="
echo "Output: $OUT"
cat "$OUT/package23_summary.json"
