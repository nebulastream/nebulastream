# /// script
# dependencies = ["matplotlib"]
# ///
# E175: the chart "Codon compile time per UDF, by phase" again, from order.jsonl (seven compiles in one worker). Usage: uv run phases_chart.py
import json, os, statistics as st
import matplotlib.pyplot as plt
here = os.path.dirname(os.path.abspath(__file__))
R = [r for r in (json.loads(l) for l in open(os.path.join(here, "order.jsonl"))) if not r["warmup"]]
labels = ["small UDF (first in worker)", "title-case UDF", "UDF with re (first use of re)", "numpy UDF (first)", "numpy UDF (second)",
          "title-case UDF (again)", "small UDF (again)"]
groups = [("parse + type check", ["parse"], "#2c6fdb"), ("Codon IR passes", ["IR passes"], "#e8643c"),
          ("IR to LLVM + link base", ["LLVM IR", "link"], "#1fb488"), ("LLVM O1", ["LLVM optimize"], "#eba200"),
          ("restore the compiler state (remove the UDF's types and IR)", ["restore"], "#e87fa8"),
          ("NES cleanup of the module (internalize, check symbols)", ["cleanup"], "#f5c2d6"),
          ("add new modules to the base state", ["extend base"], "#6a4fd8"),
          ("stdlib load (once per worker)", ["setup"], "#7d7a73"),
          ("bitcode write + read", ["Codon bitcode", "read bitcode", "bitcode"], "#c9a77c")]
pos = sorted({r["position"] for r in R})
data = []
for p in pos:
    rs = [r for r in R if r["position"] == p]
    vals = [st.mean(sum(r["phases_ms"][k] for k in keys) for r in rs) / 1000 for _, keys, _ in groups]
    total = st.mean(r["total_ms"] for r in rs) / 1000
    data.append(vals + [total - sum(vals)])
colors = [c for *_, c in groups] + ["#d6d4ce"]; names = [n for n, *_ in groups] + ["not listed by NES"]
fig, (a, b) = plt.subplots(1, 2, figsize=(17, 6.2), gridspec_kw={"width_ratios": [1.35, 1]})
y = list(range(len(pos)))[::-1]
for ax, limit in ((a, None), (b, 1.6)):
    left = [0.0] * len(pos)
    for i, (name, color) in enumerate(zip(names, colors)):
        vals = [d[i] for d in data]
        if limit is not None:
            vals = [max(0.0, min(v, limit - l)) for v, l in zip(vals, left)]
        ax.barh(y, vals, left=left, color=color, label=name, edgecolor="white", linewidth=1.5, height=0.6)
        left = [l + v for l, v in zip(left, vals)]
    for yy, d in zip(y, data):
        total = sum(d)
        if limit is not None and total > limit:
            ax.text(limit - 0.02, yy, f"{total:.2f} s →", va="center", ha="right", color="white", fontsize=10)
        else:
            ax.text(total + (0.02 if limit else 0.08), yy, f"{total:.2f} s", va="center", fontsize=10)
    ax.grid(axis="x", color="#dddddd"); ax.set_axisbelow(True); ax.spines[["top", "right"]].set_visible(False)
a.set_yticks(y); a.set_yticklabels(labels, fontsize=11); b.set_yticks([])
a.set_xlim(0, 7.6); b.set_xlim(0, 1.6)
a.set_xlabel("seconds (full scale)"); b.set_xlabel("seconds (zoom: up to 1.6 s)")
a.legend(loc="lower right", fontsize=9, frameon=False)
fig.text(0.01, 0.96, "Codon compile time per UDF, by phase", fontsize=16, weight="bold")
fig.text(0.01, 0.91, "Seven compiles in one worker, in this order, mean of 5 runs. The first UDF loads the stdlib, the first numpy UDF adds numpy to the base state. "
         "Not included: Nautilus' pipeline compile.", fontsize=10, color="#555555")
fig.tight_layout(rect=(0, 0, 1, 0.88)); fig.savefig(os.path.join(here, "phases.png"), dpi=110)
