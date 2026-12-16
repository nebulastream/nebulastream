# /// script
# requires-python = ">=3.11"
# dependencies = ["matplotlib"]
# ///
"""E186 chart: time per row of the 25 UDFBench scalar UDFs in Babelfish and in CPython, relative to plain GraalPy
(the same GraalPy 25.5.5, without Babelfish). Best of 3 rounds after the warm-up. Usage: uv run chart.py"""
import json
import math
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
data = {}
for target in ("babelfish", "graalpy", "cpython"):
    for line in open(os.path.join(HERE, "..", f"E186-{target}.jsonl")):
        record = json.loads(line)
        data.setdefault(record["udf"], {})[target] = record["best_ns_per_row"]
udfs = sorted(data, key=lambda u: data[u]["babelfish"] / data[u]["graalpy"])
series = [("babelfish", "Babelfish", "#2a6fdb"), ("cpython", "CPython", "#9a9a9a")]
fig, ax = plt.subplots(figsize=(9, 9), dpi=150)
height = 0.38
for k, (key, label, color) in enumerate(series):
    values = [data[u][key] / data[u]["graalpy"] for u in udfs]
    ax.barh([i + (k - 0.5) * height for i in range(len(udfs))], values, height=height, color=color, label=label,
            left=0, edgecolor="white", linewidth=0.5)
ax.set_xscale("log")
ax.axvline(1, color="#222222", linewidth=1)
ax.set_yticks(range(len(udfs)), [f"{u}  ({data[u]['graalpy'] / 1000:.3g} µs)" for u in udfs], fontsize=8.5)
ax.set_xlabel("time per row relative to plain GraalPy (log scale; right of 1 = slower than GraalPy)", fontsize=9)
ax.grid(axis="x", color="#e1e0d9", which="both")
ax.set_axisbelow(True)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
ratios = [data[u]["babelfish"] / data[u]["graalpy"] for u in udfs]
geomean = math.exp(sum(map(math.log, ratios)) / len(ratios))
ax.legend(frameon=False, fontsize=9, loc="lower right")
ax.set_title(f"UDFBench scalar UDFs: Babelfish and CPython against plain GraalPy\n(in brackets: GraalPy's time per row; "
             f"Babelfish geometric mean {geomean:.1f}x)", loc="left", fontsize=11)
fig.tight_layout()
fig.savefig(os.path.join(HERE, "babelfish_vs_graalpy.png"), facecolor="white")
print("geomean Babelfish/GraalPy", round(geomean, 2))
