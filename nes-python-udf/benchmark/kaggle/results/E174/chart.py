# /// script
# dependencies = ["matplotlib"]
# ///
# E174 chart: Codon compile time of each UDF in one process, by phase, for two orders. Usage: uv run chart.py
import json, os, statistics as st
import matplotlib.pyplot as plt
here = os.path.dirname(os.path.abspath(__file__))
R = [r for r in (json.loads(l) for l in open(os.path.join(here, "order.jsonl"))) if not r["warmup"]]
groups = [("stdlib setup", ["setup"], "#8c8c8c"), ("parse + type check", ["parse"], "#2c6fdb"), ("imported modules into base state", ["extend base"], "#d1495b"),
          ("IR passes", ["IR passes"], "#7fb2f0"), ("LLVM IR + link", ["LLVM IR", "link"], "#4daf7c"), ("LLVM optimize", ["LLVM optimize"], "#e07b39")]
names = {"empty": "small UDF A", "empty2": "small UDF B", "numpy_small": "numpy UDF A", "numpy_small2": "numpy UDF B", "numpy_lsa": "numpy + SciPy", }
fig, axes = plt.subplots(1, 2, figsize=(13, 5), sharey=True, gridspec_kw={"width_ratios": [6, 4]})
for ax, order, title in zip(axes, ("small_first", "numpy_first"), ("Small UDFs first", "numpy UDFs first")):
    pos = sorted({r["position"] for r in R if r["order"] == order})
    labels, bottoms = [], [0.0] * len(pos)
    for gname, keys, color in groups + [("other (restore, bitcode)", None, "#d9d9d9")]:
        vals = []
        for i, p in enumerate(pos):
            rs = [r for r in R if r["order"] == order and r["position"] == p]
            if keys is None:
                known = sum(k2 for g in groups for k2 in [st.mean(sum(r["phases_ms"][k] for k in g[1]) for r in rs)])
                vals.append((st.mean(r["total_ms"] for r in rs) - known) / 1000)
            else:
                vals.append(st.mean(sum(r["phases_ms"][k] for k in keys) for r in rs) / 1000)
        ax.bar(range(len(pos)), vals, bottom=bottoms, color=color, label=gname, edgecolor="white", linewidth=1.5, width=0.7)
        bottoms = [b + v for b, v in zip(bottoms, vals)]
    for i, b in enumerate(bottoms): ax.text(i, b + 0.1, f"{b:.2f} s", ha="center", fontsize=9)
    cases = [next(r["case"] for r in R if r["order"] == order and r["position"] == p) for p in pos]
    seen = set(); lab = []
    for c in cases: lab.append(f"{len(lab) + 1}. {names[c]}" + (" again" if c in seen else "")); seen.add(c)
    ax.set_xticks(range(len(pos))); ax.set_xticklabels(lab, fontsize=9, rotation=20, ha="right"); ax.set_title(title)
    ax.spines[["top", "right"]].set_visible(False)
axes[0].set_ylabel("Codon compile time (s), mean of 5 runs"); axes[1].legend(fontsize=8, frameon=False, loc="upper right")
fig.suptitle("Codon compiles of several UDFs in one worker process, in order"); fig.tight_layout(); fig.savefig(os.path.join(here, "order.png"), dpi=110)
