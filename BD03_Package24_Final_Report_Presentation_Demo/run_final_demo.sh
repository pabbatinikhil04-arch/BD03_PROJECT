#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
if [[ -n "${BD03_PYTHON:-}" ]]; then PY="$BD03_PYTHON"
elif command -v python3 >/dev/null 2>&1; then PY="$(command -v python3)"
elif command -v python >/dev/null 2>&1; then PY="$(command -v python)"
else echo "ERROR: Python 3 is required." >&2; exit 2; fi
printf 'Python interpreter: %s\n' "$PY"
"$PY" --version
"$PY" "BD03_Package24_Final_Report_Presentation_Demo/scripts/final_demo.py"
