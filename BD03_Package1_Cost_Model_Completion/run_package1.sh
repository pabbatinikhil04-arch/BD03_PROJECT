#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PKG="$ROOT/BD03_Package1_Cost_Model_Completion"
cd "$ROOT"

printf '%s\n' '========== BD-03 PACKAGE 1: COST MODEL COMPLETION =========='
printf 'Project root: %s\n' "$ROOT"
printf 'Package: %s\n' "$PKG"
python3 --version
mkdir -p "$ROOT/logs/job"

python3 - <<'PY'
import numpy
print("NumPy:", numpy.__version__)
PY

python3 -m py_compile \
  "$PKG/scripts/run_package1.py" \
  "$PKG/scripts/self_test.py"

PYTHONPATH="$PKG/scripts${PYTHONPATH:+:$PYTHONPATH}" \
  python3 "$PKG/scripts/self_test.py"

PYTHONPATH="$PKG/scripts${PYTHONPATH:+:$PYTHONPATH}" \
  python3 "$PKG/scripts/run_package1.py" \
  2>&1 | tee "$ROOT/logs/job/package1_cost_model_completion.log"

LATEST="$(cat "$ROOT/results/package1_cost_model_completion_v1/latest_run.txt")"
printf '\nPipeline completed. Report:\n%s/%s/package1_cost_model_completion_report.txt\n' "$ROOT" "$LATEST"
printf '\nPackage 1 execution complete. Review report target statuses before claims.\n'
