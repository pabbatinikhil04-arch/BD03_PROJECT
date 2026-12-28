#!/usr/bin/env bash
set -euo pipefail
ROOT="${BD03_PROJECT_ROOT:-$(pwd)}"
PKG="${ROOT}/BD03_Package18_AQE_Execution_Plan_Diagnostic"
SPARK_SUBMIT="${SPARK_SUBMIT:-$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit}"
echo "========== BD-03 PACKAGE 18: AQE EXECUTION-PLAN DIAGNOSTIC =========="
echo "Project root: ${ROOT}"
cd "$ROOT"
# Preflight the exact local helper import before running the test suite.
if [[ ! -f "${PKG}/scripts/package18_core.py" || ! -f "${PKG}/tests/test_package18_core.py" ]]; then
  echo "Package 18 files are incomplete. Re-extract the FIXED ZIP." >&2
  exit 3
fi
PYTHONPATH="${PKG}/scripts${PYTHONPATH:+:${PYTHONPATH}}" python3 -c \
  "from package18_core import output_signature, median, plan_features, check_signature, strategy_specs; print('Package 18 import preflight: PASS')"
PYTHONPATH="${PKG}/scripts${PYTHONPATH:+:${PYTHONPATH}}" python3 -m unittest discover -s "${PKG}/tests" -v
if [[ ! -x "$SPARK_SUBMIT" ]]; then
  echo "spark-submit not executable: $SPARK_SUBMIT" >&2
  echo "Set SPARK_SUBMIT=/path/to/spark-submit and rerun." >&2
  exit 2
fi
"$SPARK_SUBMIT" --master local[4] --driver-memory 2g \
  --conf spark.sql.shuffle.partitions=36 \
  "${PKG}/scripts/package18_pipeline.py" --project-root "$ROOT" --partitions 36 --warmups 1 --repetitions 5
