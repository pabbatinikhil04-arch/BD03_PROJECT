#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PACKAGE_DIR="$PROJECT_ROOT/BD03_Package15_LeakageSafe_Cost_Model_Validation"
cd "$PACKAGE_DIR"
PYTHON_BIN="${PYTHON_BIN:-python3}"
LATEST_INPUT="${BD03_PACKAGE15_INPUT:-}"
if [[ -z "$LATEST_INPUT" ]]; then
  LATEST_INPUT="$(find "$PROJECT_ROOT/results/job_cost_telemetry_v1" -maxdepth 1 -type d -name 'run_*' 2>/dev/null | sort | tail -1)"
fi
if [[ -z "$LATEST_INPUT" || ! -d "$LATEST_INPUT" ]]; then
  echo "ERROR: Could not find a Package 14 run under results/job_cost_telemetry_v1." >&2
  echo "Set BD03_PACKAGE15_INPUT to the exact Package 14 run directory." >&2
  exit 2
fi
STAMP="$(date -u +%Y%m%d_%H%M%S)"
OUT="$PROJECT_ROOT/results/package15_cost_model_validation_v1/run_$STAMP"
mkdir -p "$OUT"
export BD03_PROJECT_ROOT="$PROJECT_ROOT"
export BD03_PACKAGE15_INPUT="$LATEST_INPUT"
export BD03_PACKAGE15_OUT="$OUT"
export PYTHONPATH="$PACKAGE_DIR/scripts${PYTHONPATH:+:$PYTHONPATH}"
echo "========== BD-03 PACKAGE 15: LEAKAGE-SAFE COST MODEL VALIDATION =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Input Package 14: $LATEST_INPUT"
echo "Output: $OUT"
echo "Python: $($PYTHON_BIN --version 2>&1)"
"$PYTHON_BIN" -m unittest discover -s tests -p 'test_*.py' -v
"$PYTHON_BIN" -m py_compile scripts/package15_core.py scripts/package15_pipeline.py
"$PYTHON_BIN" scripts/package15_pipeline.py
