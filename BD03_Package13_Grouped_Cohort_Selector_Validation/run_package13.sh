#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PACKAGE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PACKAGE_DIR"
export PYTHONPATH="$PACKAGE_DIR/scripts${PYTHONPATH:+:$PYTHONPATH}"
PYTHON_BIN="${PYTHON_BIN:-python3}"
echo "========== BD-03 PACKAGE 13: GROUPED COHORT SELECTOR VALIDATION =========="
echo "Project root: $PROJECT_ROOT"
echo "Package: $PACKAGE_DIR"
echo "Python: $($PYTHON_BIN --version 2>&1)"
"$PYTHON_BIN" -m unittest discover -s tests -v
"$PYTHON_BIN" -m py_compile scripts/package13_core.py scripts/selector_validation_pipeline.py tests/test_package13_core.py
"$PYTHON_BIN" scripts/selector_validation_pipeline.py "$@"
