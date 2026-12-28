#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PACKAGE_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$PACKAGE_DIR"
echo "========== BD-03 PACKAGE 11: MULTIWAY SELECTOR CALIBRATION AUDIT =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Python: $(python3 --version)"

export PYTHONPATH="$PACKAGE_DIR/scripts:$PACKAGE_DIR${PYTHONPATH:+:$PYTHONPATH}"
python3 -m unittest discover -s tests -p 'test_*.py' -v
python3 -m py_compile scripts/package11_core.py
python3 scripts/package11_core.py --project-root "$PROJECT_ROOT"
