import json
from pathlib import Path

log = Path("logs/spark-events/app-20261207230425-0009")

with log.open(errors="ignore") as f:
    for line in f:
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            continue

        event = e.get("Event", "")

        if event.endswith("SparkListenerSQLExecutionStart"):
            print("\n========== SQL EXECUTION START ==========")
            print("Execution ID:", e.get("executionId"))
            print("Description:", e.get("description"))
            print("Details:", (e.get("details") or "")[:300])

        elif event.endswith("SparkListenerSQLExecutionEnd"):
            print("SQL execution finished:", e.get("executionId"))
