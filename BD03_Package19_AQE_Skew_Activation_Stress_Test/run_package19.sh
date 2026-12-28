#!/usr/bin/env bash
set -euo pipefail
ROOT="${BD03_PROJECT_ROOT:-$(pwd)}"
PKG="${ROOT}/BD03_Package19_AQE_Skew_Activation_Stress_Test"
SPARK_SUBMIT="${SPARK_SUBMIT:-$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit}"
echo "========== BD-03 PACKAGE 19: AQE SKEW ACTIVATION STRESS TEST =========="
echo "Project root: ${ROOT}"
cd "$ROOT"
if [[ ! -f "${PKG}/scripts/package19_core.py" || ! -f "${PKG}/scripts/package19_pipeline.py" || ! -f "${PKG}/tests/test_package19_core.py" ]]; then
  echo "Package 19 files are incomplete. Re-extract the complete ZIP." >&2
  exit 3
fi
PYTHONPATH="${PKG}/scripts${PYTHONPATH:+:${PYTHONPATH}}" python3 -c \
  "from package19_core import strategies, plan_features; assert len(strategies()) == 3; print('Package 19 import preflight: PASS')"
PYTHONPATH="${PKG}/scripts${PYTHONPATH:+:${PYTHONPATH}}" python3 -m unittest discover -s "${PKG}/tests" -v
if [[ ! -x "$SPARK_SUBMIT" ]]; then
  echo "spark-submit not executable: $SPARK_SUBMIT" >&2
  echo "Set SPARK_SUBMIT=/path/to/spark-submit and rerun." >&2
  exit 2
fi
"$SPARK_SUBMIT" --master local[4] --driver-memory 2g \
  --conf spark.sql.shuffle.partitions=36 \
  "${PKG}/scripts/package19_pipeline.py" --project-root "$ROOT" --partitions 36 --warmups 1 --repetitions 5
