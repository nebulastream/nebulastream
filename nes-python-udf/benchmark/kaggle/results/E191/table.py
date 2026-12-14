# Medians and ranges per UDF and phase, base against membind (no NUMA hint faults). Usage: python3 table.py runs.jsonl
import json, statistics, sys
from collections import defaultdict
names = {1: "small", 2: "title", 3: "re", 4: "numpy", 5: "numpy again", 6: "title again", 7: "small again"}
runs = [json.loads(l) for l in open(sys.argv[1])]
vals = defaultdict(list)
for r in runs:
    if r["variant"] not in ("base", "membind"): continue
    for c in r["compiles"]:
        vals[(r["variant"], c["pos"], "total")].append(c["total_ms"])
        for p, v in c["phases_ms"].items(): vals[(r["variant"], c["pos"], p)].append(v)
phases = ["total", "stdlib load", "parse + type check", "Codon IR passes", "LLVM IR", "link base", "link other", "LLVM O1", "restore", "extend base"]
for pos in range(1, 8):
    print(f"== {names[pos]}")
    for p in phases:
        b, m = vals[("base", pos, p)], vals[("membind", pos, p)]
        if not b or statistics.median(b) < 1: continue
        mb, mm = statistics.median(b), statistics.median(m)
        sep = "changed" if max(m) < min(b) or max(b) < min(m) else "overlap"
        print(f"  {p:20s} base {mb:8.1f} [{min(b):7.1f}-{max(b):7.1f}]  membind {mm:8.1f} [{min(m):7.1f}-{max(m):7.1f}]  {mm-mb:+7.1f} {sep}")
