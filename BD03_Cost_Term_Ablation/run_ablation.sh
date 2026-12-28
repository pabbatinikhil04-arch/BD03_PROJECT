#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PACKAGE_DIR="$PROJECT_ROOT/BD03_Cost_Term_Ablation"

cd "$PROJECT_ROOT"

echo "========== BD-03 COST TERM ABLATION =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Python: $(python3 --version)"

python3 -m py_compile "$PACKAGE_DIR/scripts/run_ablation.py" "$PACKAGE_DIR/scripts/self_test.py"

(
  cd "$PACKAGE_DIR/scripts"
  python3 self_test.py
)

python3 "$PACKAGE_DIR/scripts/run_ablation.py"

echo
echo "Pipeline completed. Latest output path:"
cat "$PROJECT_ROOT/results/cost_term_ablation_v1/latest_run.txt"
echo "Read cost_term_ablation_report.txt before making evaluator claims."
