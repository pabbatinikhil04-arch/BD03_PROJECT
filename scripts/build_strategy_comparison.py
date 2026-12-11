import pandas as pd
from pathlib import Path

files = [
    "results/baselines/no_change_timings.csv",
    "results/baselines/aqe_timings.csv",
    "results/mitigation/salting_timings.csv",
    "results/mitigation/broadcast_timings.csv",
    "results/mitigation/bpag_split_timings.csv",
]

frames = []

for file in files:
    df = pd.read_csv(file)

    if "mode" in df.columns:
        df = df.rename(columns={"mode": "strategy"})

    if "elapsed_seconds" not in df.columns:
        continue

    frames.append(df)

timings = pd.concat(frames, ignore_index=True)

metrics = pd.read_csv("results/all_strategy_metrics.csv")

comparison = timings.merge(
    metrics,
    on=["strategy", "dataset"],
    how="left"
)

comparison.to_csv(
    "results/strategy_comparison.csv",
    index=False
)

print("Saved: results/strategy_comparison.csv")
print("\nElapsed-time comparison:")
print(
    comparison.pivot(
        index="dataset",
        columns="strategy",
        values="elapsed_seconds"
    ).round(4).to_string()
)

print("\nShuffle and imbalance comparison:")
print(
    comparison[
        [
            "strategy",
            "dataset",
            "total_shuffle_read_bytes",
            "max_stage_task_imbalance",
            "sum_stage_duration_ms"
        ]
    ].to_string(index=False)
)
