#!/usr/bin/env bash
set -euo pipefail
ROOT="/mnt/d/SEM6/BIG DATA ANALYTICS/PROJECT"
cd "$ROOT"
PACKAGE="$ROOT/BD03_Sampled_Key_Strategy_Benchmark"
OUT="$ROOT/results/sampled_key_benchmark_v1/15pct_seed42"
LOGDIR="$ROOT/logs/job"
mkdir -p "$LOGDIR"

printf '%s\n' '========== BD-03 SAMPLED-KEY STRATEGY BENCHMARK =========='
printf 'Project root: %s\n' "$ROOT"
printf 'Protocol: 15%% sample, fixed seed 42\n'

command -v python3 >/dev/null 2>&1 || { echo 'ERROR: python3 not found in WSL'; exit 1; }
command -v spark-submit >/dev/null 2>&1 || { echo 'ERROR: spark-submit not found in WSL'; exit 1; }

for d in zipf-1.0 zipf-1.5 zipf-2.0; do
  f="$ROOT/results/oracle_sampled_v1/sampled_candidate_lists/15pct/${d}_15pct_seed42_benchmark_keys.csv"
  [[ -s "$f" ]] || { echo "ERROR: missing or empty candidate list: $f"; exit 1; }
done

[[ -s "$ROOT/results/per_key_group_benchmark_v1/per_key_group_runs.csv" ]] || {
  echo 'ERROR: original per-key benchmark run CSV not found'; exit 1;
}

if [[ -d "$OUT" ]] && find "$OUT" -mindepth 1 -print -quit | grep -q .; then
  echo "ERROR: output already exists and is not empty: $OUT"
  echo 'Do not overwrite prior results. Archive it and update the output version before rerunning.'
  exit 1
fi

python3 -m py_compile "$PACKAGE/scripts/benchmark_sampled_keys.py"

spark-submit \
  --master 'local[4]' \
  --driver-memory 2g \
  "$PACKAGE/scripts/benchmark_sampled_keys.py" \
  2>&1 | tee "$LOGDIR/sampled_key_benchmark_15pct_seed42.log"

echo
echo 'SAMPLED-KEY BENCHMARK COMPLETED.'
echo "Read: $OUT/sampled_key_benchmark_report.txt"
