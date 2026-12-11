import json
from pathlib import Path

log = Path("logs/spark-events/app-20261207230425-0009")

with log.open(errors="ignore") as f:
    for line in f:
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            continue

        if e.get("Event", "").endswith("SparkListenerSQLExecutionStart"):
            print("\n========== EXECUTION ==========")
            print("ID:", e.get("executionId"))
            print("Description:", e.get("description"))

            plan = e.get("physicalPlanDescription", "")
            print("Physical plan:")
            print(plan[:1800] if plan else "Not recorded")

