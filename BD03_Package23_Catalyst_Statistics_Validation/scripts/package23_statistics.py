#!/usr/bin/env python3
"""Statistical evaluation of the measured Package14 Spark SQL runtime matrix."""
from __future__ import annotations
import argparse, json
from datetime import datetime, timezone
from pathlib import Path
from package23_core import read_csv, write_csv, validate_package14, paired_statistics


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--package14', required=True, type=Path)
    ap.add_argument('--package22', required=True, type=Path)
    ap.add_argument('--output', required=True, type=Path)
    args = ap.parse_args()
    p14, p22, out = args.package14.resolve(), args.package22.resolve(), args.output.resolve()
    required14 = ['package14_summary.json', 'multiway_benchmark_runs.csv',
                  'multiway_benchmark_summary.csv', 'multiway_correctness_validation.csv']
    missing = [f for f in required14 if not (p14 / f).is_file()]
    if missing: raise FileNotFoundError('Package14 files missing: ' + ', '.join(missing))
    if not (p22 / 'package22_summary.json').is_file():
        raise FileNotFoundError(f'Package22 summary missing: {p22 / "package22_summary.json"}')
    s14 = json.loads((p14 / 'package14_summary.json').read_text(encoding='utf-8'))
    s22 = json.loads((p22 / 'package22_summary.json').read_text(encoding='utf-8'))
    runs = read_csv(p14 / 'multiway_benchmark_runs.csv')
    medians = read_csv(p14 / 'multiway_benchmark_summary.csv')
    correctness = read_csv(p14 / 'multiway_correctness_validation.csv')
    errors = validate_package14(s14, runs, medians, correctness)
    if errors: raise ValueError('Package14 input validation failed: ' + ' | '.join(errors))
    if out.exists(): raise FileExistsError(f'Refusing to overwrite output: {out}')
    out.mkdir(parents=True)
    workloads, fried, wilcoxon, nemenyi, ranks, repeatability = paired_statistics(medians)
    write_csv(out / 'paired_wilcoxon_holm.csv', wilcoxon)
    write_csv(out / 'nemenyi_critical_difference.csv', nemenyi)
    write_csv(out / 'workload_strategy_ranks.csv', ranks)
    write_csv(out / 'between_workload_repeatability.csv', repeatability)
    write_csv(out / 'statistical_input_validation.csv', [
        {'check': 'package14_status_pass', 'passed': True, 'observed': s14.get('status')},
        {'check': 'measured_rows_450', 'passed': len([r for r in runs if r.get('run_type') == 'MEASURED']) == 450, 'observed': len([r for r in runs if r.get('run_type') == 'MEASURED'])},
        {'check': 'median_rows_90', 'passed': len(medians) == 90, 'observed': len(medians)},
        {'check': 'correctness_rows_90', 'passed': len(correctness) == 90, 'observed': len(correctness)},
        {'check': 'all_correctness_pass', 'passed': all(r.get('correctness') == 'PASS' and int(r.get('mismatched_groups', -1)) == 0 for r in correctness), 'observed': 'all Package14 strategy/workload labels'},
    ])
    model_metrics = s22.get('model_metrics_by_strategy', {})
    target_gate = s22.get('evaluator_targets', {})
    loco = s22.get('loco_model_selector_metrics', {})
    policy = s22.get('training_only_global_policy_metrics', {})
    model_rows = []
    for strategy, metrics in sorted(model_metrics.items()):
        model_rows.append({'strategy': strategy, 'mape_pct': metrics.get('mape_pct'),
                           'spearman_runtime': metrics.get('spearman'),
                           'mape_target_25pct': 'PASS' if metrics.get('mape_pct', 1e9) <= 25 else 'NOT_MET',
                           'spearman_target_0_80': 'PASS' if metrics.get('spearman', -1) >= .80 else 'NOT_MET'})
    if model_rows: write_csv(out / 'package22_model_gate_detail.csv', model_rows)
    else: model_rows = []
    fried_row = {'test': 'Friedman rank test', 'statistic': fried['friedman_chi_square'],
                 'degrees_freedom': fried['degrees_freedom'], 'p_value': fried['p_value_chi_square_approx'],
                 'alpha': .05, 'significant': fried['p_value_chi_square_approx'] < .05,
                 'blocks': fried['n_blocks'], 'strategies': fried['k_strategies'],
                 'tie_correction': fried['tie_correction'], 'p_value_method': 'chi-square approximation'}
    write_csv(out / 'friedman_omnibus.csv', [fried_row])
    summary = {
        'status': 'PASS_PACKAGE23_STATISTICAL_AND_CATALYST_DIAGNOSTIC_INPUTS',
        'package14_input': str(p14), 'package22_input': str(p22),
        'workloads': len(workloads), 'strategies': fried['k_strategies'],
        'measured_run_rows': len([r for r in runs if r.get('run_type') == 'MEASURED']),
        'strategy_median_rows': len(medians), 'correctness_rows': len(correctness),
        'friedman': fried_row, 'average_strategy_ranks': fried['average_ranks'],
        'paired_wilcoxon_comparisons': len(wilcoxon), 'holm_adjustment': True,
        'nemenyi_critical_difference': nemenyi[0]['critical_difference'] if nemenyi else None,
        'package22_loco_selector': loco, 'package22_training_only_global_policy': policy,
        'package22_evaluator_target_gates': target_gate,
        'post_execution_telemetry_used_as_predictor': False,
        'statistical_interpretation': 'Paired per-workload strategy medians; exact conditional Wilcoxon signed-rank p-values with Holm correction; Friedman chi-square approximation; Nemenyi critical-difference screen uses tabulated q=2.728 approximation.',
        'catalyst_status': 'PENDING_SPARK_EXTENSION_PROBE',
        'scale_status': 'PENDING_SPARK_EXTENSION_PROBE',
        'output_directory': str(out), 'generated_utc': datetime.now(timezone.utc).isoformat()
    }
    (out / 'package23_summary.json').write_text(json.dumps(summary, indent=2) + '\n', encoding='utf-8')
    lines = [
        'BD-03 PACKAGE 23 — CATALYST HOOK AND INFERENTIAL STATISTICS', '=' * 68,
        f"Status: {summary['status']}", f'Package14 workloads: {len(workloads)}; strategies: {fried["k_strategies"]}; measured runs: 450',
        f"Friedman: chi-square={fried['friedman_chi_square']:.4f}, df={fried['degrees_freedom']}, p≈{fried['p_value_chi_square_approx']:.6g}",
        'Average ranks (1=fastest): ' + ', '.join(f'{k}={v:.3f}' for k, v in fried['average_ranks'].items()),
        'Paired Wilcoxon: 10 two-sided exact comparisons; Holm adjusted p-values and rank-biserial effects are in paired_wilcoxon_holm.csv.',
        f"Nemenyi approximate critical difference: {nemenyi[0]['critical_difference']:.4f}; see nemenyi_critical_difference.csv.",
        f"Package22 LOCO selector: exact={loco.get('exact_winner_accuracy_pct')}%, within10={loco.get('within_10pct_pct')}%, mean regret={loco.get('mean_regret_pct')}%.",
        f"Training-only policy: exact={policy.get('exact_winner_accuracy_pct')}%, within10={policy.get('within_10pct_pct')}%, mean regret={policy.get('mean_regret_pct')}%.",
        'No post-execution telemetry is used as a predictor.',
        'These tests compare the five Package14 Spark SQL strategies; Package21 logical pair-allocation numbers are not runtime labels.',
        'Catalyst/JVM diagnostic and scale results are pending the Spark probe.'
    ]
    (out / 'package23_statistics_report.txt').write_text('\n'.join(lines) + '\n', encoding='utf-8')
    print('Package23 statistical analysis: PASS')
    print('Friedman:', json.dumps(fried_row, sort_keys=True))
    print('Average ranks:', json.dumps(fried['average_ranks'], sort_keys=True))
    print('Output:', out)

if __name__ == '__main__': main()
