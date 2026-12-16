# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Median throughput per placement, threads, workload and implementation from run_numa_matrix.sh output.

Usage: python3 summarize_numa_matrix.py <result dir> [--json]
Prints a markdown table (or JSON rows) with the median, min and max of the runs.
"""

import csv
import json
import statistics
import sys
from pathlib import Path

PLACEMENTS = ["smt", "ccx", "node", "node-smt", "socket", "cross-socket", "all-nodes", "unpinned"]


def load(directory: Path):
    groups = {}
    for name in PLACEMENTS:
        path = directory / f"{name}.csv"
        if not path.exists():
            continue
        lines = [line for line in path.read_text().splitlines() if line and not line.startswith("#")]
        for row in csv.DictReader(lines, fieldnames=["placement", "impl", "workload", "threads", "run", "mops"]):
            if row["impl"] == "impl":
                continue
            key = (row["placement"], int(row["threads"]), row["workload"], row["impl"])
            groups.setdefault(key, []).append(float(row["mops"]))
    return groups


def main():
    directory = Path(sys.argv[1])
    groups = load(directory)
    rows = []
    for (placement, threads, workload, impl), values in groups.items():
        rows.append(
            {
                "placement": placement,
                "threads": threads,
                "workload": workload,
                "impl": impl,
                "median": round(statistics.median(values), 3),
                "min": round(min(values), 3),
                "max": round(max(values), 3),
                "runs": len(values),
            }
        )
    rows.sort(key=lambda r: (r["workload"], PLACEMENTS.index(r["placement"]), r["threads"], r["impl"]))
    if "--json" in sys.argv:
        print(json.dumps(rows))
        return
    by_key = {(r["placement"], r["threads"], r["workload"], r["impl"]): r for r in rows}
    print("| Workload | Placement | Threads | legacy M/s | ring M/s | counter-only M/s | ring / legacy |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for r in rows:
        if r["impl"] != "ring":
            continue
        key = (r["placement"], r["threads"], r["workload"])
        legacy = by_key[(*key, "legacy")]["median"]
        counter = by_key[(*key, "counter-only")]["median"]
        print(f"| {r['workload']} | {r['placement']} | {r['threads']} | {legacy:.2f} | {r['median']:.2f} | {counter:.1f} | {r['median'] / legacy:.1f}x |")


if __name__ == "__main__":
    main()
