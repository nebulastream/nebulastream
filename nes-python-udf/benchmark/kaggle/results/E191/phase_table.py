# Per UDF and phase, without NUMA hint faults (variant membind, 10 runs): median, range, and the change against the UDF
# before it (changed only if the ranges do not overlap). Usage: python3 phase_table.py [variant]
import json, os, statistics, sys
from collections import defaultdict
here = os.path.dirname(os.path.abspath(__file__))
variant = sys.argv[1] if len(sys.argv) > 1 else "membind"
names = {1: "small", 2: "title", 3: "re", 4: "numpy", 5: "numpy again", 6: "title again", 7: "small again"}
vals = defaultdict(list)
for line in open(os.path.join(here, "runs.jsonl")):
    r = json.loads(line)
    if r["variant"] != variant: continue
    for c in r["compiles"]:
        vals[(c["pos"], "total")].append(c["total_ms"])
        for p, v in c["phases_ms"].items(): vals[(c["pos"], p)].append(v)
phases = sorted({p for _, p in vals}, key=lambda p: -statistics.median(vals[(4, p)] or [0]))
print(f"variant {variant}, runs {len(vals[(1, 'total')])}")
for p in ["total"] + [p for p in phases if p != "total"]:
    row = []
    for pos in range(1, 8):
        x = vals.get((pos, p), [0.0]) or [0.0]
        m = statistics.median(x)
        mark = ""
        if pos > 1:
            y = vals.get((pos - 1, p), [0.0]) or [0.0]
            mark = "↑" if min(x) > max(y) else "↓" if max(x) < min(y) else "="
        row.append(f"{m:7.1f}{mark}({max(x) - min(x):4.1f})")
    print(f"{p[:20]:20s} " + " ".join(row))
