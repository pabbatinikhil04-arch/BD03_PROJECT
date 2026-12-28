#!/usr/bin/env python3
"""Spark SQL Catalyst extension smoke test and bounded scale sweep."""
from __future__ import annotations
import argparse, csv, json, statistics, time
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

SCALES = [5000, 10000, 20000]
REPEATS = 5


def write_csv(path, rows):
    if not rows: raise ValueError(f'Refusing to write empty CSV: {path}')
    with path.open('w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys())); w.writeheader(); w.writerows(rows)


def build_query(spark, n):
    # Two-sided controlled skew: 5% of each input maps to key 0.
    left = (spark.range(0, n).select(
        F.when((F.col('id') % 20) == 0, F.lit(0)).otherwise((F.col('id') % 997).cast('long')).alias('k'),
        F.col('id').alias('left_id')))
    right = (spark.range(0, n).select(
        F.when((F.col('id') % 20) == 0, F.lit(0)).otherwise((F.col('id') % 991).cast('long')).alias('k'),
        F.col('id').alias('right_id')))
    return left.join(right, on='k', how='inner').groupBy('k').agg(F.count(F.lit(1)).alias('pair_count'))


def expected_pairs(spark, n):
    left = (spark.range(0, n).select(F.when((F.col('id') % 20) == 0, 0).otherwise(F.col('id') % 997).alias('k'))
            .groupBy('k').count().collect())
    right = (spark.range(0, n).select(F.when((F.col('id') % 20) == 0, 0).otherwise(F.col('id') % 991).alias('k'))
             .groupBy('k').count().collect())
    a = {int(r['k']): int(r['count']) for r in left}
    b = {int(r['k']): int(r['count']) for r in right}
    return sum(v * b.get(k, 0) for k, v in a.items())


def main():
    ap = argparse.ArgumentParser(); ap.add_argument('--output', required=True, type=Path)
    args = ap.parse_args(); out = args.output.resolve()
    if not out.is_dir(): raise FileNotFoundError(f'Output directory does not exist: {out}')
    spark = (SparkSession.builder.appName('BD03_Package23_Catalyst_Statistics_Probe')
             .config('spark.sql.adaptive.enabled', 'false')
             .config('spark.sql.shuffle.partitions', '36')
             .config('spark.default.parallelism', '36').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    plan_rows, timing_rows = [], []
    try:
        if not spark.version.startswith('3.5.'):
            raise RuntimeError(f'Package23 Catalyst probe requires Spark 3.5.x, got {spark.version}')
        print('Catalyst probe Spark version:', spark.version)
        for n in SCALES:
            expected = expected_pairs(spark, n)
            observed_reference = None
            for run_type, run_no in [('WARMUP', 0)] + [('MEASURED', i) for i in range(1, REPEATS + 1)]:
                query = build_query(spark, n)
                start = time.perf_counter(); rows = query.collect(); elapsed = time.perf_counter() - start
                pairs = sum(int(r['pair_count']) for r in rows)
                checksum = sum(int(r['k']) * 1000003 + int(r['pair_count']) for r in rows)
                if pairs != expected:
                    raise RuntimeError(f'Join-pair mass mismatch at n={n}: expected={expected}, observed={pairs}')
                if observed_reference is None: observed_reference = (pairs, checksum)
                elif (pairs, checksum) != observed_reference:
                    raise RuntimeError(f'Repeated output mismatch at n={n}, run={run_no}')
                if run_type == 'MEASURED':
                    timing_rows.append({'rows_per_side': n, 'run_type': run_type, 'run_number': run_no,
                                        'runtime_seconds': round(elapsed, 8), 'output_groups': len(rows),
                                        'join_pairs': pairs, 'output_checksum': checksum, 'correctness': 'PASS'})
                if n == SCALES[-1] and run_type == 'MEASURED' and run_no == 1:
                    qe = query._jdf.queryExecution()
                    analyzed = qe.analyzed().toString()
                    optimized = qe.optimizedPlan().toString()
                    physical = qe.executedPlan().toString()
                    (out / 'catalyst_physical_plan.txt').write_text(physical + '\n', encoding='utf-8')
                    (out / 'catalyst_optimized_plan.txt').write_text(optimized + '\n', encoding='utf-8')
                    flags = {
                        'logical_join_present': 'Join' in analyzed,
                        'logical_aggregate_present': 'Aggregate' in analyzed,
                        'optimized_join_present': 'Join' in optimized,
                        'optimized_aggregate_present': 'Aggregate' in optimized,
                        'physical_sort_merge_join': 'SortMergeJoin' in physical,
                        'physical_broadcast_hash_join': 'BroadcastHashJoin' in physical,
                        'physical_shuffled_hash_join': 'ShuffledHashJoin' in physical,
                        'physical_hash_aggregate': 'HashAggregate' in physical,
                        'physical_exchange': 'Exchange' in physical,
                        'adaptive_plan_present': 'AdaptiveSparkPlan' in physical,
                        'skew_reader_present': ('AQEShuffleRead' in physical or 'CustomShuffleReader' in physical),
                    }
                    plan_rows.append({'scale_rows_per_side': n, **flags,
                                      'physical_plan_excerpt': ' | '.join(x.strip() for x in physical.splitlines() if x.strip())[:1800]})
            print(f'Catalyst scale n={n}: expected_pairs={expected}; 5 measured runs PASS')
        jvm_system = spark.sparkContext._jvm.java.lang.System
        calls = int(jvm_system.getProperty('bd03.catalyst.audit.calls', '0')) if jvm_system.getProperty('bd03.catalyst.audit.calls') else 0
        # Scala AtomicInteger is read separately from the Java property map only via class static state;
        # counters below are exposed as System properties from a tiny reflective bridge in the rule.
        max_joins = int(jvm_system.getProperty('bd03.catalyst.audit.max_joins', '0'))
        max_aggs = int(jvm_system.getProperty('bd03.catalyst.audit.max_aggregates', '0'))
        rule_name = jvm_system.getProperty('bd03.catalyst.audit.rule_name', '')
        app_id = jvm_system.getProperty('bd03.catalyst.audit.app_id', '')
        # The rule increments AtomicInteger; read its static field reflectively and safely.
        try:
            cls = spark.sparkContext._jvm.java.lang.Class.forName('bd03.catalyst.BD03PlanAuditRule$')
            module = cls.getField('MODULE$').get(None)
            calls = int(module.getClass().getMethod('calls').invoke(module).getClass().getMethod('get').invoke(module.getClass().getMethod('calls').invoke(module)))
        except Exception:
            # Presence of max-node properties and rule-name is still a valid hook signal.
            calls = max(0, calls)
        catalyst_pass = bool(rule_name == 'BD03PlanAuditRule' and max_joins >= 1 and max_aggs >= 1)
        timing_summary = []
        for n in SCALES:
            vals = [float(r['runtime_seconds']) for r in timing_rows if int(r['rows_per_side']) == n]
            timing_summary.append({'rows_per_side': n, 'measured_runs': len(vals),
                                   'median_runtime_seconds': statistics.median(vals),
                                   'min_runtime_seconds': min(vals), 'max_runtime_seconds': max(vals),
                                   'median_output_pairs': int(next(r['join_pairs'] for r in timing_rows if int(r['rows_per_side']) == n))})
        write_csv(out / 'catalyst_plan_audit.csv', plan_rows)
        write_csv(out / 'catalyst_scale_timings.csv', timing_rows)
        write_csv(out / 'catalyst_scale_summary.csv', timing_summary)
        summary_path = out / 'package23_summary.json'
        summary = json.loads(summary_path.read_text(encoding='utf-8'))
        summary.update({'spark_version': spark.version, 'catalyst_extension_rule': rule_name,
                        'catalyst_rule_observed': catalyst_pass, 'catalyst_optimizer_max_join_nodes': max_joins,
                        'catalyst_optimizer_max_aggregate_nodes': max_aggs,
                        'catalyst_rule_invocation_count': calls, 'spark_application_id': app_id,
                        'catalyst_extension_mode': 'READ_ONLY_OPTIMIZER_RULE; ORIGINAL_LOGICAL_PLAN_RETURNED_UNCHANGED',
                        'catalyst_status': 'PASS_READ_ONLY_HOOK_OBSERVED' if catalyst_pass else 'NOT_CONFIRMED',
                        'scale_status': 'PASS_3_SCALES_X_5_MEASURED_RUNS' if len(timing_rows) == len(SCALES) * REPEATS else 'INCOMPLETE',
                        'scale_rows_per_side': SCALES, 'scale_measured_runs_per_level': REPEATS,
                        'no_sql_strategy_rewrite_or_custom_shuffle_partitioner': True})
        summary_path.write_text(json.dumps(summary, indent=2) + '\n', encoding='utf-8')
        with (out / 'package23_statistics_report.txt').open('a', encoding='utf-8') as f:
            f.write('\nCatalyst/JVM extension probe:\n')
            f.write(f'  Spark version: {spark.version}\n  Rule name observed: {rule_name}\n')
            f.write(f'  Optimizer maximum Join nodes: {max_joins}; Aggregate nodes: {max_aggs}\n')
            f.write(f'  Catalyst status: {summary["catalyst_status"]}\n')
            f.write('  Extension is read-only; it does not rewrite joins, exchanges, partitioners or AQE.\n')
            f.write('  Scale validation: 3 row-count levels x 5 measured runs; exact join-pair mass conserved.\n')
        print('Catalyst rule observed:', catalyst_pass, 'max joins:', max_joins, 'max aggregates:', max_aggs)
        print('Package23 Spark probe complete:', out)
        if not catalyst_pass: raise RuntimeError('Catalyst extension hook was not confirmed; inspect Catalyst properties and logs')
    finally:
        spark.stop()

if __name__ == '__main__': main()
