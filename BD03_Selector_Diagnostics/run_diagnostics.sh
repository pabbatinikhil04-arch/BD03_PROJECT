#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
cd "$PROJECT_ROOT"
python3 -m py_compile BD03_Selector_Diagnostics/scripts/diagnose_selector.py
python3 BD03_Selector_Diagnostics/scripts/diagnose_selector.py
