#!/usr/bin/env bash
set -euo pipefail
ROOT="/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
PACKAGE="$ROOT/BD03_Statistical_Component_Evaluation"
cd "$ROOT"
echo "========== BD-03 STATISTICAL + COMPONENT EVALUATION =========="
echo "Project root: $ROOT"
python3 --version
python3 -m py_compile "$PACKAGE/scripts/run_evaluation.py"
python3 "$PACKAGE/scripts/run_evaluation.py"
echo
echo "Evaluation completed. Read results/statistical_component_evaluation_v1/statistical_evaluation_report.txt"
