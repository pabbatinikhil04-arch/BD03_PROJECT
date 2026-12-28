#!/usr/bin/env bash
set -euo pipefail

PACKAGE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$PACKAGE_DIR/.." && pwd)"
SCRIPT_DIR="$PACKAGE_DIR/scripts"
LOG_DIR="$PROJECT_ROOT/logs/job"
mkdir -p "$LOG_DIR"

cd "$PROJECT_ROOT"
echo "========== BD-03 PER-KEY COST MODEL + SELECTOR =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo

command -v python3 >/dev/null 2>&1 || { echo "ERROR: python3 not found in WSL"; exit 2; }
python3 -c 'import numpy; print("NumPy:", numpy.__version__)' || { echo "ERROR: NumPy is required; install with python3 -m pip install numpy"; exit 2; }

python3 -m py_compile \
  "$SCRIPT_DIR/build_per_key_cost_model.py" \
  "$SCRIPT_DIR/self_test.py"

echo "[1/2] Running offline self-test..."
python3 "$SCRIPT_DIR/self_test.py"

echo
echo "[2/2] Building and evaluating the per-key-group cost model..."
python3 "$SCRIPT_DIR/build_per_key_cost_model.py" 2>&1 | tee "$LOG_DIR/per_key_cost_model_v1.log"

echo
echo "Pipeline completed. Read: results/per_key_cost_model_v1/cost_model_selector_report.txt"
