import json
from pathlib import Path

log = Path(
    "logs/spark-events/app-20261207230425-0009"
)

with log.open(errors="ignore") as f:
    for line in f:
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue

        name = event.get("Event", "")

        if name == "SparkListenerJobStart":
            print("\n========== JOB START ==========")
            print("Job ID:", event.get("Job ID"))
            print("Stage IDs:", event.get("Stage IDs"))

            props = event.get("Properties") or {}

            for key, value in props.items():
                if any(x in key.lower() for x in
                       ["description", "execution", "callsite"]):
                    print(key, ":", value)

        elif name == "SparkListenerSQLExecutionStart":
            print("\n========== SQL EXECUTION ==========")
            print(json.dumps(event, indent=2)[:2500])
