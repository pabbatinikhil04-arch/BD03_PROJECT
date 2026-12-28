import csv
from pathlib import Path

ROOT = Path.cwd()
SEARCH_ROOTS = [
    ROOT / "results",
]

TOKENS = [
    "skew",
    "key_count",
    "exact_key",
    "bpag",
    "sampling",
    "routing",
    "lower_bound",
    "heavy",
]

matches = []

for base in SEARCH_ROOTS:
    if not base.exists():
        continue

    for path in base.rglob("*.csv"):
        relative = path.relative_to(ROOT).as_posix().lower()
        if any(token in relative for token in TOKENS):
            matches.append(path)

print("========== PRE-EXECUTION FEATURE FILE INVENTORY ==========")
print("Matching CSV files:", len(matches))

for path in sorted(matches):
    print("\nFILE:", path.relative_to(ROOT))
    print("SIZE:", path.stat().st_size, "bytes")

    try:
        with path.open(
            "r", newline="", encoding="utf-8-sig", errors="replace"
        ) as f:
            reader = csv.DictReader(f)
            print("COLUMNS:", reader.fieldnames)

            for i, row in enumerate(reader):
                if i >= 2:
                    break
                print("SAMPLE:", row)
    except Exception as exc:
        print("READ WARNING:", exc)

print("\nInventory completed.")
