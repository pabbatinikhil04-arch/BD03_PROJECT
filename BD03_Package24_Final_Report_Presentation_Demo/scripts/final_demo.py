#!/usr/bin/env python3
"""Read-only BD-03 final demo. It inspects existing result folders and writes nothing."""
from pathlib import Path
import json, sys

ROOT = Path.cwd()


def latest_run(relative):
    base = ROOT / relative
    if not base.exists():
        return None
    runs = sorted([p for p in base.glob('run_*') if p.is_dir()], key=lambda p: p.name)
    return runs[-1] if runs else None


def load_json(path):
    try:
        with open(path, encoding='utf-8') as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return None


def pct(v):
    return 'n/a' if v is None else f'{float(v):.2f}%'


def main():
    print('=' * 74)
    print('BD-03 FINAL LIVE DEMO — EXISTING SPARK EVIDENCE (READ ONLY)')
    print('Project root:', ROOT)
    print('=' * 74)
    paths = {
        'Package 20 BPAG-R': 'results/bpag_fidelity_reproduction_v1',
        'Package 21 four-strategy feasibility': 'results/integrated_strategy_feasibility_v1',
        'Package 22 cost model and selector': 'results/package22_cost_model_selector_v1',
        'Package 23 statistics and Catalyst': 'results/package23_catalyst_statistics_v1',
    }
    data = {}
    for label, rel in paths.items():
        run = latest_run(rel)
        if not run:
            print(f'[MISSING] {label}: {rel}')
            data[label] = None
            continue
        summary_name = {'Package 20 BPAG-R':'package20_summary.json',
                        'Package 21 four-strategy feasibility':'package21_summary.json',
                        'Package 22 cost model and selector':'package22_summary.json',
                        'Package 23 statistics and Catalyst':'package23_summary.json'}[label]
        s = load_json(run / summary_name)
        data[label] = (run, s)
        print(f'\n[{"FOUND" if s else "SUMMARY MISSING"}] {label}')
        print('  run:', run)
        if not s:
            continue
        print('  status:', s.get('status', 'unknown'))
        if label.startswith('Package 20'):
            print('  correctness rows/failures:', s.get('correctness_rows'), '/', s.get('correctness_failures'))
            print('  load conservation failures:', s.get('load_conservation_failures'))
            print('  paper fidelity:', s.get('paper_fidelity_status'))
        elif label.startswith('Package 21'):
            print('  workloads/correctness/failures:', s.get('workloads'), s.get('correctness_checks'), s.get('correctness_failures'))
            print('  scope:', s.get('scope'))
        elif label.startswith('Package 22'):
            loco=s.get('loco_model_selector_metrics') or s.get('loco_selector_metrics') or s.get('loco_selector') or {}
            baseline=s.get('training_only_global_policy_metrics') or s.get('training_only_policy_metrics') or s.get('training_only_policy') or {}
            print('  LOCO exact / within10 / mean regret:', loco.get('exact_winner_accuracy_pct'), loco.get('within_10pct_pct'), loco.get('mean_regret_pct'))
            print('  global policy exact / within10 / mean regret:', baseline.get('exact_winner_accuracy_pct'), baseline.get('within_10pct_pct'), baseline.get('mean_regret_pct'))
            print('  evaluator gates:', s.get('evaluator_targets') or s.get('evaluator_target_gates'))
        elif label.startswith('Package 23'):
            fr=s.get('friedman', {})
            print('  Friedman statistic / p:', fr.get('statistic'), fr.get('p_value'))
            print('  average ranks:', s.get('average_strategy_ranks'))
            print('  Catalyst status / mode:', s.get('catalyst_status'), s.get('catalyst_extension_mode'))
            print('  scale status:', s.get('scale_status'))
    # Package 22 summaries differ by generated schema: also show source-run report if present.
    print('\n' + '-' * 74)
    print('KEY TAKEAWAYS')
    print('1. AQE ranked first on the tested 18-workload JOB SQL comparison.')
    print('2. Salting reduces logical hot-key concentration but carries replication overhead.')
    print('3. BPAG-R is an adapted audit, not a full paper reproduction or hot-key splitter.')
    print('4. The Package 22 LOCO selector misses exact-accuracy and within-10% regret targets.')
    print('5. Package 23 proves a read-only Catalyst hook, not a strategy-changing optimizer rule.')
    print('\nThis demo reads existing evidence only; it does not rerun benchmarks or alter results.')
    missing = [k for k,v in data.items() if v is None]
    if missing:
        print('\nWARNING: some package outputs are missing. Do not claim a complete demo until restored.')
        return 2
    print('\nFINAL DEMO INVENTORY: PASS')
    return 0

if __name__ == '__main__':
    raise SystemExit(main())
