import json
from pathlib import Path

folder = Path("logs/spark-events")

files = sorted(
    [p for p in folder.iterdir()
     if p.is_file() and p.name.startswith("app-")],
    key=lambda p: p.stat().st_mtime,
    reverse=True
)

for log in files[:4]:
    app = "Unknown"
    groups = {}

    with log.open(errors="ignore") as f:
        for line in f:
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue

            if e.get("Event") == "SparkListenerApplicationStart":
                app = e.get("App Name", "Unknown")

            if e.get("Event") == "SparkListenerJobStart":
                props = e.get("Properties") or {}
                group = props.get("spark.jobGroup.id")

                if group:
                    groups[group] = groups.get(group, 0) + 1

    print("\nEvent log:", log.name)
    print("Application:", app)

    for group, count in sorted(groups.items()):
        print(f"  {group}: {count} jobs")

