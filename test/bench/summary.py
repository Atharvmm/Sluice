"""SL-N2–N5. Aggregate only complete, comparable local repetitions."""
import json
import math
import statistics
import sys
from pathlib import Path


def aggregate(repetitions):
    groups = {}
    for run in repetitions:
        seen = set()
        for row in run:
            case = row["case"]
            if case in seen:
                raise ValueError(f"duplicate {case}")
            seen.add(case)
            metrics = groups.setdefault(case, {})
            for key, value in row.items():
                if key == "case":
                    continue
                if not math.isfinite(value):
                    raise ValueError(f"non-finite {key}")
                metrics.setdefault(key, []).append(value)
    if not groups:
        raise ValueError("no observations")
    result = {}
    for case, metrics in groups.items():
        if not metrics or any(len(v) != len(repetitions) for v in metrics.values()):
            raise ValueError(f"missing measurements for {case}")
        result[case] = {key: [statistics.median(v), min(v), max(v)]
                        for key, v in metrics.items()}
    return result


if __name__ == "__main__":
    runs = []
    for path in sys.argv[1:]:
        lines = Path(path).read_text().splitlines()
        runs.append([json.loads(line.split("BENCH ", 1)[1])
                     for line in lines if "BENCH {" in line])
    measurements = aggregate(runs)
    for number in range(1, 7):
        if not any(key.startswith(f"B{number}") for key in measurements):
            raise SystemExit(f"missing B{number}")
    print(json.dumps(measurements, indent=2, sort_keys=True))
