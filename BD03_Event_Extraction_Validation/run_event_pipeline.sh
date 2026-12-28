#!/usr/bin/env bash
set -Eeuo pipefail

DEFAULT_ROOT="/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
PROJECT_ROOT="${BD03_PROJECT_ROOT:-$DEFAULT_ROOT}"
BUNDLE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

say() { printf '\n[%s] %s\n' "$(date '+%H:%M:%S')" "$1"; }
fail() { printf '\nERROR: %s\n' "$1" >&2; exit 2; }

say "BD-03 event extraction and validation pipeline"
[ -d "$PROJECT_ROOT" ] || fail "Project root not found: $PROJECT_ROOT. Set BD03_PROJECT_ROOT if your path differs."
[ -f "$PROJECT_ROOT/results/per_key_group_benchmark_v1/per_key_group_runs.csv" ] || fail "Missing per_key_group_runs.csv. Complete the per-key benchmark first."
[ -f "$PROJECT_ROOT/results/per_key_group_benchmark_v1/per_key_group_validation.csv" ] || fail "Missing per_key_group_validation.csv."
[ -f "$PROJECT_ROOT/results/per_key_group_benchmark_v1/per_key_group_strategy_summary.csv" ] || fail "Missing per_key_group_strategy_summary.csv."
[ -f "$PROJECT_ROOT/results/per_key_group_benchmark_v1/per_key_group_exhaustive_best.csv" ] || fail "Missing per_key_group_exhaustive_best.csv."
[ -d "$PROJECT_ROOT/logs/spark-events-local/per_key_group_v1" ] || fail "Missing Spark event-log directory."

PYTHON="$(command -v python3 || true)"
[ -n "$PYTHON" ] || fail "python3 was not found. Open WSL Ubuntu and install Python 3."

say "Python version"
"$PYTHON" --version

say "Compile-checking the pipeline scripts"
"$PYTHON" -m py_compile \
  "$BUNDLE_DIR/scripts/extract_event_metrics.py" \
  "$BUNDLE_DIR/scripts/validate_event_metrics.py" \
  "$BUNDLE_DIR/scripts/self_test.py"

say "Running offline extractor self-test"
"$PYTHON" "$BUNDLE_DIR/scripts/self_test.py"

say "Extracting Spark event metrics (no Spark job will be run)"
"$PYTHON" "$BUNDLE_DIR/scripts/extract_event_metrics.py" \
  --project-root "$PROJECT_ROOT"

say "Validating benchmark, correctness, plan and event-metric alignment"
"$PYTHON" "$BUNDLE_DIR/scripts/validate_event_metrics.py" \
  --project-root "$PROJECT_ROOT"

say "Pipeline completed"
printf '\nOutputs are in:\n%s\n' \
  "$PROJECT_ROOT/results/per_key_group_benchmark_v1/event_extraction_v1"
printf '\nRead event_metrics_validation_report.txt before using the metrics for cost-model training.\n'
