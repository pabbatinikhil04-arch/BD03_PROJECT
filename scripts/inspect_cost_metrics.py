import json
from pathlib import Path
from collections import defaultdict

logs = {
    "no_change": "app-20261207231833-0011",
    "aqe": "app-20261207231855-0012",
    "salting": "app-20261207231916-0013",
    "broadcast": "app-20261207231957-0014",
    "bpag_style_split": "app-20261207231444-0010"
}

folder = Path("logs/spark-events")

for strategy, filename in logs.items():
    path = folder / filename
    totals = defaultdict(int)

    with path.open(errors="ignore") as f:
        for line in f:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue

            if event.get("Event") != "SparkListenerTaskEnd":
                continue

            metrics = event.get("Task Metrics") or {}
            reason = event.get("Task End Reason") or {}

            if reason.get("Reason") != "Success":
                continue

            totals["executor_run_time_ms"] += metrics.get(
                "Executor Run Time", 0
            )
            totals["executor_cpu_time_ns"] += metrics.get(
                "Executor CPU Time", 0
            )
            totals["memory_bytes_spilled"] += metrics.get(
                "Memory Bytes Spilled", 0
            )
            totals["disk_bytes_spilled"] += metrics.get(
                "Disk Bytes Spilled", 0
            )

            read = metrics.get("Shuffle Read Metrics") or {}
            write = metrics.get("Shuffle Write Metrics") or {}

            totals["shuffle_fetch_wait_ms"] += read.get(
                "Fetch Wait Time", 0
            )
            totals["shuffle_write_time_ns"] += write.get(
                "Shuffle Write Time", 0
            )

    print("\n==========", strategy, "==========")
    for metric, value in totals.items():
        print(f"{metric}: {value}")

