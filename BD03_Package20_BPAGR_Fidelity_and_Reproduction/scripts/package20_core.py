"""Pure-Python helpers for BPAG-R fidelity/reproduction audit."""
from __future__ import annotations

import hashlib
import json
import math
import statistics
from typing import Dict, Iterable, List, Mapping, Sequence


def median(values: Sequence[float]) -> float:
    if not values:
        raise ValueError("median requires at least one value")
    return float(statistics.median(values))


def load_metrics(loads: Sequence[float], total_rows: int, max_key_rows: int) -> dict:
    if not loads:
        raise ValueError("loads cannot be empty")
    if any((not math.isfinite(float(x))) or float(x) < 0 for x in loads):
        raise ValueError("loads must be finite and non-negative")
    if total_rows < 0 or max_key_rows < 0:
        raise ValueError("row counts cannot be negative")
    values = [float(x) for x in loads]
    avg = sum(values) / len(values)
    sd = statistics.pstdev(values) if len(values) > 1 else 0.0
    return {
        "partition_count": len(values),
        "nonempty_partitions": sum(x > 0 for x in values),
        "min_partition_rows": min(values),
        "median_partition_rows": median(values),
        "mean_partition_rows": avg,
        "max_partition_rows": max(values),
        "max_to_mean": (max(values) / avg) if avg else 0.0,
        "cv": (sd / avg) if avg else 0.0,
        "max_single_key_fraction": (max_key_rows / total_rows) if total_rows else 0.0,
        "load_conservation": abs(sum(values) - total_rows) < 1e-6,
    }


def stable_signature(counts: Mapping[int, int]) -> str:
    payload = "\n".join(f"{int(k)}:{int(counts[k])}" for k in sorted(counts))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def audit_findings() -> list[dict]:
    """Paper-based implementation status; deviations are explicit and scoped."""
    return [
        {
            "component": "Algorithm 1 - importance-based step sampling",
            "paper_requirement": "Partition-local step-size sampling; accept/reject from sigma1+sigma2 >= 0.5; advance by step+1.",
            "current_status": "ADAPTED_IMPLEMENTATION",
            "evidence": "step_size_sample implements a seeded Python simulation over collected partition key sequences; it is not Spark map-side parallel sampling with shared Thash.",
            "remaining_gap": "The driver-side collection/simulation is not the paper's executor-side sampling implementation.",
        },
        {
            "component": "Algorithm 2 - key distribution estimation",
            "paper_requirement": "Aggregate sampled key frequencies across map partitions and divide by sampling ratio.",
            "current_status": "FORMULA_IMPLEMENTED",
            "evidence": "estimate_key_distribution scales observed sample counts by 1/sample_rate.",
            "remaining_gap": "Sampling collection and per-partition aggregation are orchestrated by the Python adapter, not paper-native distributed map tasks.",
        },
        {
            "component": "Equations 9-11 - partition granularity",
            "paper_requirement": "Ap=pc/Cluc; Bp=GCD(Vmax,Ap); Np=pc/Bp, with phi adjustment when GCD is too small.",
            "current_status": "ADAPTED_IMPLEMENTATION",
            "evidence": "calculate_partition_count uses rounded Ap, integer GCD and a simplified phi adjustment.",
            "remaining_gap": "Rounding and phi adjustment are an engineering interpretation; match the paper's exact operand-adjustment procedure before claiming equation-level reproduction.",
        },
        {
            "component": "Algorithm 3 - high-weight key placement",
            "paper_requirement": "Select an eligible split with greatest remaining weight; record key-to-split in R; reduce split weight by estimated frequency; mark split unavailable at threshold.",
            "current_status": "ADAPTED_GREEDY_INTERPRETATION",
            "evidence": "assign_high_weight_keys sorts keys by descending estimate and selects maximum remaining capacity.",
            "remaining_gap": "The paper's prose/inequality around Wi and Wavg*tol is internally ambiguous; current code closes a split when remaining capacity falls below a reserve derived from 1-tolerance.",
        },
        {
            "component": "Algorithm 4 - low-weight key placement",
            "paper_requirement": "Try MurmurHash destination; on overflow choose (t+Di) mod Np using pseudo-random D; record collision in Tc; reuse Tc for later occurrences.",
            "current_status": "ADAPTED_IMPLEMENTATION",
            "evidence": "assign_low_weight_keys uses MurmurHash3, a seeded shuffled offset list and a conflict table.",
            "remaining_gap": "The current adapter restarts the offset scan for each key and uses a least-loaded fallback if no candidate fits; this is not a byte-for-byte reproduction of the paper's D_i sequence behavior.",
        },
        {
            "component": "Algorithm 5 - shuffle/getPartition integration",
            "paper_requirement": "At shuffle, consult high-weight map R; otherwise consult Tc/MurmurHash and emit the chosen reduce partition.",
            "current_status": "NOT_INTEGRATED_AS_SPARK_SHUFFLE_PARTITIONER",
            "evidence": "The current package family builds driver-side key-to-partition plans and audits assignments; there is no custom Spark 3.5 JVM/Catalyst partitioner wired into SQL exchange planning.",
            "remaining_gap": "Implement and validate a real Spark partitioner or approved Spark SQL extension, including SQL output equality.",
        },
    ]


def json_dumps(obj) -> str:
    return json.dumps(obj, indent=2, sort_keys=True)
