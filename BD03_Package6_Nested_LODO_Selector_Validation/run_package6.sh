#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PKG="$ROOT/BD03_Package6_Nested_LODO_Selector_Validation"
cd "$ROOT"
printf '%s\n' '========== BD-03 PACKAGE 6: NESTED LODO SELECTOR VALIDATION =========='
printf 'Project root: %s\nPackage: %s\n' "$ROOT" "$PKG"
python3 --version
python3 - <<'PY'
try:
    import numpy as np
    print("NumPy:", np.__version__)
except Exception as exc:
    raise SystemExit("NumPy is required. Run with the same Python environment used for Package 1.") from exc
PY
python3 -m py_compile "$PKG/scripts/package6_selector.py" "$PKG/scripts/test_package6.py"
PYTHONPATH="$PKG/scripts${PYTHONPATH:+:$PYTHONPATH}" python3 "$PKG/scripts/test_package6.py"
PYTHONPATH="$PKG/scripts${PYTHONPATH:+:$PYTHONPATH}" python3 "$PKG/scripts/package6_selector.py" \
  2>&1 | tee "$ROOT/logs/job/package6_nested_lodo_selector.log"
printf '\nPackage 6 finished. Review the PASS / TARGET_NOT_MET statuses in its output report.\n'
