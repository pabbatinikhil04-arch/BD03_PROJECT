#!/usr/bin/env bash
set -euo pipefail
PROJECT_ROOT="$(pwd)"
PACKAGE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PYTHONPATH="$PACKAGE_DIR/scripts${PYTHONPATH:+:$PYTHONPATH}"

printf '%s\n' '========== BD-03 PACKAGE 20: BPAG-R FIDELITY & REPRODUCTION =========='
printf 'Project root: %s\n' "$PROJECT_ROOT"
printf 'Package: %s\n' "$PACKAGE_DIR"

python3 - <<'PY'
import importlib.util
from pathlib import Path
p = Path(__import__('os').environ['PYTHONPATH'].split(':')[0])
for name in ('bpag_r_core.py', 'package20_core.py', 'package20_pipeline.py'):
    assert (p / name).is_file(), f"Missing package source: {name}"
assert importlib.util.spec_from_file_location('p20_core', p / 'package20_core.py') is not None
print('Package 20 import preflight: PASS')
PY

python3 -m unittest discover -s "$PACKAGE_DIR/tests" -v
python3 -m py_compile "$PACKAGE_DIR"/scripts/*.py "$PACKAGE_DIR"/tests/*.py

SPARK_SUBMIT="${SPARK_SUBMIT:-}"
if [[ -z "$SPARK_SUBMIT" ]]; then
  if [[ -n "${SPARK_HOME:-}" && -x "$SPARK_HOME/bin/spark-submit" ]]; then
    SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"
  elif [[ -x /home/nikhil/spark-3.5.7-bin-hadoop3/bin/spark-submit ]]; then
    SPARK_SUBMIT=/home/nikhil/spark-3.5.7-bin-hadoop3/bin/spark-submit
  else
    SPARK_SUBMIT="$(command -v spark-submit || true)"
  fi
fi
if [[ -z "$SPARK_SUBMIT" || ! -x "$SPARK_SUBMIT" ]]; then
  echo 'ERROR: spark-submit not found. Set SPARK_SUBMIT or SPARK_HOME.' >&2
  exit 2
fi

"$SPARK_SUBMIT" --master local[4] --driver-memory 2g \
  "$PACKAGE_DIR/scripts/package20_pipeline.py"
