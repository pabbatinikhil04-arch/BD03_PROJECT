
import csv
import glob
import os
import math
import statistics

BASE = os.path.expanduser(
    "~/BD03_PROJECT/results/exact_key_counts"
)

OUTPUT = os.path.expanduser(
    "~/BD03_PROJECT/results/skew_statistics.csv"
)

rows = []

for case_dir in sorted(glob.glob(BASE + "/*")):
    case = os.path.basename(case_dir)
    files = glob.glob(case_dir + "/part-*.csv")

    if not files:
        raise FileNotFoundError(f"No CSV found for {case}")

    counts = []

    for filename in files:
        with open(filename, newline="") as f:
            reader = csv.DictReader(f)
            for record in reader:
                counts.append(int(record["key_count"]))

    counts.sort(reverse=True)

    total = sum(counts)
    distinct = len(counts)
    maximum = counts[0]
    median = statistics.median(counts)
    mean = total / distinct

    top10_share = sum(counts[:10]) / total
    top1_share = maximum / total

    hhi = sum((x / total) ** 2 for x in counts)

    rows.append({
        "dataset": case,
        "non_null_rows": total,
        "distinct_keys": distinct,
        "max_frequency": maximum,
        "mean_frequency": round(mean, 4),
        "median_frequency": median,
        "top1_share": round(top1_share, 6),
        "top10_share": round(top10_share, 6),
        "hhi": round(hhi, 8)
    })

with open(OUTPUT, "w", newline="") as f:
    writer = csv.DictWriter(
        f,
        fieldnames=rows[0].keys()
    )
    writer.writeheader()
    writer.writerows(rows)

print("\nSKEW STATISTICS")
for row in rows:
    print(row)

print("\nSaved:", OUTPUT)
