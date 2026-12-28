#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PACKAGE_DIR="$PROJECT_ROOT/BD03_Package2_JOB_Multiway_Workloads"
cd "$PROJECT_ROOT"
echo "========== BD-03 PACKAGE 2: JOB MULTIWAY WORKLOADS =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
python3 --version
python3 -m py_compile "$PACKAGE_DIR/scripts/job_workload_pipeline.py" "$PACKAGE_DIR/scripts/self_test.py"
python3 "$PACKAGE_DIR/scripts/self_test.py"
if ! command -v spark-submit >/dev/null 2>&1; then
  CANDIDATE=""
  if [[ -n "${SPARK_HOME:-}" && -x "$SPARK_HOME/bin/spark-submit" ]]; then
    CANDIDATE="$SPARK_HOME/bin/spark-submit"
  else
    CANDIDATE="$(find /opt /usr/local "$HOME" -type f -name spark-submit -print -quit 2>/dev/null || true)"
  fi
  if [[ -z "$CANDIDATE" ]]; then
    echo "ERROR: spark-submit not found. Set SPARK_HOME to your existing Spark 3.5 installation."
    exit 2
  fi
  CANDIDATE="$(readlink -f "$CANDIDATE")"
  export SPARK_HOME="$(dirname "$(dirname "$CANDIDATE")")"
  export PATH="$SPARK_HOME/bin:$PATH"
fi
export PYSPARK_PYTHON="$(command -v python3)"
export PYSPARK_DRIVER_PYTHON="$(command -v python3)"
mkdir -p "$PROJECT_ROOT/logs/job" "$PROJECT_ROOT/results"
echo "Spark executable: $(command -v spark-submit)"
spark-submit --version 2>&1 | head -n 8
LOG="$PROJECT_ROOT/logs/job/package2_job_workloads.log"
echo "Starting bounded JOB workloads. Cardinality guards are enabled."
spark-submit --master 'local[4]' --driver-memory 2g \
  "$PACKAGE_DIR/scripts/job_workload_pipeline.py" 2>&1 | tee "$LOG"
echo "Package 2 completed. Read the generated job_workload_report.txt."
