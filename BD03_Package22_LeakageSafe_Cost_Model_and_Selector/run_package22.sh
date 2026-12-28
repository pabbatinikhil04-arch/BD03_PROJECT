#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="${BD03_PROJECT_ROOT:-$(pwd)}"
PACKAGE_DIR="$PROJECT_ROOT/BD03_Package22_LeakageSafe_Cost_Model_and_Selector"
if [[ ! -d "$PACKAGE_DIR/scripts" ]]; then echo "Package folder not found: $PACKAGE_DIR" >&2; exit 2; fi
if [[ -z "${BD03_PACKAGE22_INPUT:-}" ]]; then
  ROOT="$PROJECT_ROOT/results/job_cost_telemetry_v1"
  if [[ ! -d "$ROOT" ]]; then echo "Package14 result folder not found: $ROOT" >&2; exit 2; fi
  INPUT="$(find "$ROOT" -mindepth 1 -maxdepth 1 -type d -name 'run_*' | sort | tail -n 1)"
else INPUT="$BD03_PACKAGE22_INPUT"; fi
if [[ -z "$INPUT" || ! -d "$INPUT" ]]; then echo "No valid Package14 input run found. Set BD03_PACKAGE22_INPUT." >&2; exit 2; fi
export BD03_PROJECT_ROOT="$PROJECT_ROOT"
export BD03_PACKAGE22_INPUT="$INPUT"
export PYTHONPATH="$PACKAGE_DIR/scripts${PYTHONPATH:+:$PYTHONPATH}"
# Prefer python3 because many Ubuntu/WSL installations do not provide a `python` alias.
if [[ -n "${BD03_PYTHON:-}" ]]; then
  PYTHON_BIN="$BD03_PYTHON"
elif command -v python3 >/dev/null 2>&1; then
  PYTHON_BIN="$(command -v python3)"
elif command -v python >/dev/null 2>&1; then
  PYTHON_BIN="$(command -v python)"
else
  echo "Python interpreter not found. Install python3 or set BD03_PYTHON to its executable path." >&2
  exit 127
fi
if [[ ! -x "$PYTHON_BIN" ]]; then
  echo "Configured Python interpreter is not executable: $PYTHON_BIN" >&2
  exit 127
fi
echo "Python interpreter: $PYTHON_BIN"
"$PYTHON_BIN" --version
echo "========== BD-03 PACKAGE 22: LEAKAGE-SAFE COST MODEL & SELECTOR =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Package14 input: $INPUT"
"$PYTHON_BIN" -m unittest discover -s "$PACKAGE_DIR/tests" -p 'test_*.py' -v
"$PYTHON_BIN" -m py_compile "$PACKAGE_DIR/scripts/package22_core.py" "$PACKAGE_DIR/scripts/package22_pipeline.py" "$PACKAGE_DIR/scripts/predict_strategy.py"
"$PYTHON_BIN" "$PACKAGE_DIR/scripts/package22_pipeline.py"
