# Per UDF: ns per row and compile ms of each variant and pass; median and range; "changed" if the ranges do not overlap.
import glob, json, os, re, statistics, sys
from collections import defaultdict
results = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../../results")
ns, comp = defaultdict(list), defaultdict(list)
for path in sorted(glob.glob(results + f"/E194{sys.argv[1] if len(sys.argv) > 1 else ''}-*-p*.jsonl")):
    v = re.search(r"E194\w?-(\w+)-p\d", path).group(1)
    for line in open(path):
        r = json.loads(line); ns[(v, r["udf"])].append(r["ns_per_row"]); comp[(v, r["udf"])].append(r["compile_ms"])
def cell(d, v, u, ref):
    x = d[(v, u)]; m = statistics.median(x); mark = ""
    if v != "default":
        b = d[("default", u)]; mark = "*" if max(x) < min(b) or max(b) < min(x) else ""
        return f"{m:8.0f} [{min(x):6.0f}-{max(x):6.0f}] {m / statistics.median(b) - 1:+6.1%}{mark:1s}"
    return f"{m:8.0f} [{min(x):6.0f}-{max(x):6.0f}]"
udfs = sorted({u for _, u in ns})
print("ns per row: median [range], change against default (* = ranges do not overlap)")
print(f"{'udf':17s} {'default':24s} {'membind':32s} {'thp':32s}")
for u in udfs: print(f"{u:17s} {cell(ns, 'default', u, None)} {cell(ns, 'membind', u, None)} {cell(ns, 'thp', u, None)}")
print("\ncompile ms")
for u in udfs: print(f"{u:17s} {cell(comp, 'default', u, None)} {cell(comp, 'membind', u, None)} {cell(comp, 'thp', u, None)}")
