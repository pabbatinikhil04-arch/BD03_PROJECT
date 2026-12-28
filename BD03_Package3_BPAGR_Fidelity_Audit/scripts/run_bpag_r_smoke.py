#!/usr/bin/env python3
from __future__ import annotations
import argparse, csv, json, math, random, statistics
from collections import Counter
from pathlib import Path
import sys

PACKAGE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PACKAGE))
from src.bpag_r_core import build_bpag_r_plan, recommend_partition_count, sample_partitions, stable_key_hash


def write_csv(path: Path, rows, fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader(); w.writerows(rows)


def metrics(counts):
    vals = list(counts)
    med = statistics.median(vals) if vals else 0
    return {
        "partitions": len(vals), "total_rows": sum(vals),
        "min_partition_rows": min(vals) if vals else 0,
        "max_partition_rows": max(vals) if vals else 0,
        "median_partition_rows": med,
        "max_to_median_ratio": (max(vals) / med) if med else 0.0,
        "coefficient_of_variation": (statistics.pstdev(vals) / statistics.mean(vals)) if vals and statistics.mean(vals) else 0.0,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--output", required=True)
    ap.add_argument("--rows", type=int, default=100000)
    ap.add_argument("--distinct-keys", type=int, default=2000)
    ap.add_argument("--zipf-s", type=float, default=1.0)
    ap.add_argument("--source-partitions", type=int, default=36)
    ap.add_argument("--target-partitions", type=int, default=36)
    ap.add_argument("--sample-ratio", type=float, default=0.15)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    if args.rows < 1000 or args.distinct_keys < 10 or args.source_partitions < 2 or args.target_partitions < 2:
        raise SystemExit("Use rows>=1000, distinct-keys>=10, and at least 2 source/target partitions.")

    out = Path(args.output); out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(args.seed)
    ranks = list(range(1, args.distinct_keys + 1))
    weights = [1.0 / (r ** args.zipf_s) for r in ranks]
    keys = [f"key_{i:06d}" for i in range(args.distinct_keys)]
    generated = rng.choices(keys, weights=weights, k=args.rows)

    # Distribute records into map-side partitions, then apply Algorithm 1 per partition.
    source_parts = [[] for _ in range(args.source_partitions)]
    for i, key in enumerate(generated):
        source_parts[i % args.source_partitions].append(key)
    sampled_freq, sampled_rows, total_rows = sample_partitions(source_parts, args.sample_ratio, args.seed)
    if not sampled_freq:
        raise RuntimeError("Sampling produced no keys.")

    sample_count = sampled_rows
    vmax = max(sampled_freq.values())
    eq11 = recommend_partition_count(sample_count, vmax, args.source_partitions)
    plan = build_bpag_r_plan(
        sampled_freq, args.sample_ratio, args.target_partitions,
        high_weight_percent=10.0, hash_seed=args.seed,
    )

    baseline_counts = [0] * args.target_partitions
    bpag_counts = [0] * args.target_partitions
    exact_key_counts = Counter(generated)
    for key in generated:
        baseline_counts[stable_key_hash(key, args.seed) % args.target_partitions] += 1
        bpag_counts[plan.get_partition(key)] += 1

    baseline = metrics(baseline_counts)
    bpag = metrics(bpag_counts)
    comparison = [
        {"method": "MURMURHASH_BASELINE", **baseline},
        {"method": "BPAG_R_PAPER_INSPIRED", **bpag},
    ]
    write_csv(out / "partition_balance_comparison.csv", comparison,
              ["method", "partitions", "total_rows", "min_partition_rows", "max_partition_rows",
               "median_partition_rows", "max_to_median_ratio", "coefficient_of_variation"])

    key_rows = []
    for key in sorted(exact_key_counts, key=lambda k: (-exact_key_counts[k], k)):
        key_rows.append({
            "key": key,
            "exact_frequency_validation_only": exact_key_counts[key],
            "sampled_frequency": sampled_freq.get(key, 0),
            "estimated_frequency": plan.estimated_frequencies.get(key, 0.0),
            "weight_class": "HWKP" if key in plan.high_weight_keys else ("LWKP" if key in sampled_freq else "UNSAMPLED"),
            "assigned_partition": plan.get_partition(key),
        })
    write_csv(out / "key_partition_map.csv", key_rows,
              ["key", "exact_frequency_validation_only", "sampled_frequency", "estimated_frequency", "weight_class", "assigned_partition"])

    audit = [
        {"paper_component": "Algorithm 1: step-size sampling", "status": "IMPLEMENTED_WITH_EXPLICIT_BOUNDED_FALLBACK", "evidence": "Per-source-partition sample; randomized step; sigma acceptance; μ constraints; accepted-step pointer advance."},
        {"paper_component": "Algorithm 2: frequency estimation", "status": "IMPLEMENTED", "evidence": "Aggregated sampled counts scaled by 1/sample_ratio."},
        {"paper_component": "Equation 11: advised partition count", "status": "RAW_FORMULA_IMPLEMENTED", "evidence": "Np=pc/gcd(Vmax,Ap), Ap=floor(pc/executor_cores); near-composite GCD correction is not claimed."},
        {"paper_component": "Algorithm 3: HWKP weighted allocation", "status": "PAPER_INSPIRED_INTERPRETATION", "evidence": "Top 10% estimated keys assigned by greedy remaining split weight; paper's tag semantics are ambiguous in extracted pseudocode."},
        {"paper_component": "Algorithm 4: LWKP MurmurHash and collision probing", "status": "IMPLEMENTED_WITH_DETERMINISTIC_PROBE_SEQUENCE", "evidence": "MurmurHash3 x86_32; tolerance check; p=(t+Di)%Np; conflict map Tc; safe least-loaded fallback."},
        {"paper_component": "Algorithm 5: partition lookup", "status": "IMPLEMENTED", "evidence": "Lookup order R then Tc then hash fallback."},
        {"paper_component": "Figure 8: partition distribution", "status": "SYNTHETIC_ANALOGUE_ONLY", "evidence": "Zipf-synthetic comparison with 36 target partitions; not the authors' exact original dataset or full Spark 2.4.8 environment."},
        {"paper_component": "Spark integration", "status": "RDD_LEVEL_PORT_NOT_CATALYST", "evidence": "This package is a portable core/audit, not a JVM Partitioner patch or Catalyst optimizer rule."},
    ]
    write_csv(out / "paper_fidelity_audit.csv", audit, ["paper_component", "status", "evidence"])

    summary = {
        "status": "PASS_SMOKE_TEST_NOT_FULL_PAPER_REPRODUCTION",
        "rows": total_rows,
        "distinct_keys": len(exact_key_counts),
        "zipf_s": args.zipf_s,
        "source_partitions": args.source_partitions,
        "target_partitions": args.target_partitions,
        "sample_ratio": args.sample_ratio,
        "sampled_rows": sampled_rows,
        "sampled_distinct_keys": len(sampled_freq),
        "equation_11": eq11,
        "equation_11_warning": "GCD is 1; paper describes a Vmax/Ap granularity adjustment before treating the raw Np as final." if eq11["gcd_adjustment_required"] else "Raw Eq. (11) GCD is greater than 1; paper-specific adjustment still requires fidelity review.",
        "baseline_metrics": baseline,
        "bpag_r_metrics": bpag,
        "accuracy_note": "Exact frequencies appear only in the output validation column; the partition plan is built from sampled frequencies.",
    }
    (out / "bpag_r_smoke_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    print("BPAG-R smoke test outputs:", out)


if __name__ == "__main__":
    main()
