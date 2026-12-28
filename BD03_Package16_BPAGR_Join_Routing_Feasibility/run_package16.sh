#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="$(pwd)"
PACKAGE_DIR="$PROJECT_ROOT/BD03_Package16_BPAGR_Join_Routing_Feasibility"
PYTHON_BIN="${PYTHON_BIN:-python3}"
SPARK_SUBMIT="${SPARK_SUBMIT:-/home/nikhil/spark-3.5.7-bin-hadoop3/bin/spark-submit}"
if [[ ! -d "$PACKAGE_DIR" ]]; then echo "Package directory missing: $PACKAGE_DIR" >&2; exit 2; fi
if [[ ! -x "$SPARK_SUBMIT" ]]; then echo "Spark submit not executable: $SPARK_SUBMIT" >&2; exit 2; fi
export BD03_PROJECT_ROOT="$PROJECT_ROOT"
export BD03_PACKAGE16_INPUT_RUN="${BD03_PACKAGE16_INPUT_RUN:-}"
if [[ -z "$BD03_PACKAGE16_INPUT_RUN" ]]; then
  BD03_PACKAGE16_INPUT_RUN="$(find "$PROJECT_ROOT/results/job_cost_telemetry_v1" -maxdepth 2 -type f -name cohort_profile.csv -printf '%h\n' 2>/dev/null | sort | tail -1)"
  export BD03_PACKAGE16_INPUT_RUN
fi
if [[ -z "$BD03_PACKAGE16_INPUT_RUN" || ! -f "$BD03_PACKAGE16_INPUT_RUN/cohort_profile.csv" ]]; then
  echo "Could not find Package 14 cohort_profile.csv. Set BD03_PACKAGE16_INPUT_RUN to the Package 14 run directory." >&2
  exit 2
fi
STAMP="$(date -u +%Y%m%d_%H%M%S)"
OUT="$PROJECT_ROOT/results/bpag_r_join_routing_v1/run_$STAMP"
export BD03_PACKAGE16_OUT="$OUT"
mkdir -p "$OUT"
cd "$PACKAGE_DIR"
export PYTHONPATH="$PACKAGE_DIR/scripts${PYTHONPATH:+:$PYTHONPATH}"
echo "========== BD-03 PACKAGE 16: BPAG-R JOIN ROUTING FEASIBILITY =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Package 14 input: $BD03_PACKAGE16_INPUT_RUN"
echo "Output: $OUT"
echo "Python: $($PYTHON_BIN --version)"
"$PYTHON_BIN" -m unittest discover -s tests -p 'test_*.py' -v
"$PYTHON_BIN" -m py_compile scripts/package16_core.py scripts/bpag_r_core.py scripts/package16_pipeline.py
"$SPARK_SUBMIT" --master local[4] --driver-memory 2g \
  --conf spark.sql.shuffle.partitions=36 \
  --conf spark.default.parallelism=36 \
  scripts/package16_pipeline.py
