#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
PACKAGE_DIR="$PROJECT_ROOT/BD03_Oracle_Sampled_Strategy_Comparison"

printf '%s\n' '========== BD-03 ORACLE VS SAMPLED STRATEGY COMPARISON =========='
printf 'Project root: %s\n' "$PROJECT_ROOT"
printf 'Package: %s\n' "$PACKAGE_DIR"

cd "$PROJECT_ROOT"

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 not found in WSL."
  exit 1
fi

python3 --version
python3 -m py_compile \
  "$PACKAGE_DIR/scripts/compare_oracle_sampled.py" \
  "$PACKAGE_DIR/scripts/self_test.py"

python3 "$PACKAGE_DIR/scripts/self_test.py"
python3 "$PACKAGE_DIR/scripts/compare_oracle_sampled.py"

echo
echo "COMPARISON COMPLETED. Read the newest report under:"
echo "results/oracle_sampled_strategy_comparison_v1/"
