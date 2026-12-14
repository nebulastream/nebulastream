# /// script
# dependencies = ["matplotlib"]
# ///
# Chart: median compile time per UDF for the default setup, without NUMA hint faults, and with huge pages. Usage: uv run analyze.py
import json, os, statistics
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
here = os.path.dirname(os.path.abspath(__file__))
names = ["small", "title", "re", "numpy", "numpy\nagain", "title\nagain", "small\nagain"]
variants = [("base", "Default (NUMA balancing on)", "#7f7f7f"), ("membind", "Memory bound to one NUMA node", "#2f6fd6"),
            ("thp", "Transparent huge pages (malloc)", "#e8663d")]
totals, faults, systime = defaultdict(list), defaultdict(list), defaultdict(list)
for line in open(os.path.join(here, "runs.jsonl")):
    r = json.loads(line)
    faults[r["variant"]].append(r["minflt"]); systime[r["variant"]].append(r["sys_s"])
    for c in r["compiles"]: totals[(r["variant"], c["pos"])].append(c["total_ms"])
summary = {v: dict(runs=len(faults[v]), minflt=statistics.median(faults[v]), sys_s=statistics.median(systime[v]),
                   total_ms={p: statistics.median(totals[(v, p)]) for p in range(1, 8)}) for v in faults}
json.dump(summary, open(os.path.join(here, "summary.json"), "w"), indent=1)
fig, ax = plt.subplots(figsize=(9, 4.2))
width = 0.27
for i, (v, label, color) in enumerate(variants):
    xs = [p - 1 + (i - 1) * width for p in range(1, 8)]
    ys = [summary[v]["total_ms"][p] / 1000 for p in range(1, 8)]
    ax.bar(xs, ys, width=width - 0.03, color=color, label=f"{label}: {summary[v]['minflt'] / 1e6:.2f} M page faults per process")
    for x, y in zip(xs, ys): ax.text(x, y + 0.05, f"{y:.2f}", ha="center", fontsize=6.5, rotation=90)
ax.set_xticks(range(7), names, fontsize=9)
ax.set_ylabel("Compile time, median (s)"); ax.set_ylim(0, 8.8)
ax.set_title("Codon compile time per UDF in one process, by memory setup", fontsize=11)
ax.spines[["top", "right"]].set_visible(False); ax.grid(axis="y", color="#dddddd"); ax.set_axisbelow(True)
ax.legend(fontsize=8, frameon=False, loc="upper right")
fig.tight_layout(); fig.savefig(os.path.join(here, "memory_setup.png"), dpi=160)
print(json.dumps(summary, indent=1))
