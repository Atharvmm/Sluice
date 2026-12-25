"""SL-N5. Sample the two real process IDs separately during steady input."""
import json
import sys
from pathlib import Path

root, component = sys.argv[1:]
row = {"case": "B5-process-" + component}
for worker in ("source", "sink"):
    path = Path(root) / f"{worker}-{component}.stats"
    samples = [line.split() for line in path.read_text().splitlines()]
    row[worker + "_peak_rss_mib"] = max(float(rss) / 1024 for rss, _ in samples)
    row[worker + "_peak_cpu_pct"] = max(float(cpu) for _, cpu in samples)
print("BENCH", json.dumps(row))
