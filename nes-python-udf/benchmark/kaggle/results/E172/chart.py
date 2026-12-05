# /// script
# dependencies = ["matplotlib", "numpy"]
# ///
# E172: phases.png, the compile time of each case by phase (mean of the runs without the warm-up), with the range of the totals over the runs. Usage: chart.py
import json
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
rows = [json.loads(l) for l in open("phases.jsonl") if not json.loads(l)["warmup"]]
CASES = [("empty", "empty"), ("numpy_small", "numpy"), ("numpy_lsa", "numpy +\nSciPy solver"), ("import_port", "port imported,\nnothing called"),
         ("whole_port", "whole port"), ("assign_window", "assign_window\n(today's query)")]
GROUPS = [("Stdlib setup (once per process)", ["setup"], "#8c96a3"), ("Parse + type check", ["parse"], "#2a6fdb"), ("Codon IR passes", ["IR passes"], "#7fb2f0"),
          ("LLVM IR + link", ["LLVM IR", "link"], "#5b8c5a"), ("LLVM optimization (O1)", ["LLVM optimize"], "#e8853d"),
          ("Bitcode write, read, cleanup", ["Codon bitcode", "read bitcode", "cleanup", "bitcode", "prepare"], "#c9b26b"),
          ("Base state: restore, import modules", ["restore", "extend base"], "#c0504d"), ("JIT (O3, machine code)", None, "#7b5ea7")]
fig, ax = plt.subplots(figsize=(10, 4.6), dpi=170)
for x, (case, _) in enumerate(CASES):
    runs = [r for r in rows if r["case"] == case]; bottom = 0
    for name, keys, color in GROUPS:
        value = np.mean([r["runner"]["jit_ms"] if keys is None else sum(r["phases_ms"].get(k, 0) for k in keys) for r in runs]) / 1000
        ax.bar(x, value, bottom=bottom, color=color, width=.62, edgecolor="white", linewidth=1); bottom += value
    totals = [(r["total_ms"] + r["runner"]["jit_ms"]) / 1000 for r in runs]
    ax.text(x, bottom + 1, f"{np.mean(totals):.1f} s\n({min(totals):.1f}–{max(totals):.1f})", ha="center", fontsize=8.5)
ax.set_xticks(range(len(CASES)), [c[1] for c in CASES], fontsize=9); ax.set_ylabel("Seconds until the UDF runs"); ax.set_ylim(0, 75)
ax.set_title("Codon compile time by phase, 5 runs per case (range of the totals in brackets)", loc="left", fontsize=10.5)
ax.legend([plt.Rectangle((0, 0), 1, 1, color=g[2]) for g in GROUPS], [g[0] for g in GROUPS], loc="upper left", fontsize=8.5, frameon=False)
for s in ("top", "right"): ax.spines[s].set_visible(False)
ax.grid(axis="y", color="#dddddd", linewidth=.6); ax.set_axisbelow(True); fig.savefig("phases.png", bbox_inches="tight")
