"""E198: per UDF of the 7-UDF order, total and phases, filter off against on: median [min-max] in ms over the rounds.
A phase counts as changed only if the ranges of the two variants do not overlap."""
import json, statistics, sys, collections
names = ["small", "title", "re", "numpy", "numpy again", "title again", "small again"]
BASE, OTHER = (sys.argv[2], sys.argv[3]) if len(sys.argv) > 3 else ("off", "on")
runs = [json.loads(l) for l in open(sys.argv[1] if len(sys.argv) > 1 else "runs.jsonl")]
data = collections.defaultdict(lambda: collections.defaultdict(list))
for run in runs:
    assert run["exit"] == 0, run
    for c in run["compiles"]:
        data[(run["variant"], c["pos"])]["total"].append(c["total_ms"])
        for phase, ms in c["phases_ms"].items():
            data[(run["variant"], c["pos"])][phase].append(ms)
def fmt(values):
    return f"{statistics.median(values):7.1f} [{min(values):.0f}-{max(values):.0f}]"
for pos, name in enumerate(names, 1):
    off, on = data[(BASE, pos)], data[(OTHER, pos)]
    print(f"== {name} (n={len(off['total'])}/{len(on['total'])})")
    for phase in off:
        a, b = off[phase], on.get(phase, [0])
        if max(statistics.median(a), statistics.median(b)) < 1:
            continue
        mark = "=" if not (max(b) < min(a) or min(b) > max(a)) else ("↓" if statistics.median(b) < statistics.median(a) else "↑")
        print(f"  {phase:24} off {fmt(a)}  on {fmt(b)}  {statistics.median(b) - statistics.median(a):+7.1f} {mark}")
