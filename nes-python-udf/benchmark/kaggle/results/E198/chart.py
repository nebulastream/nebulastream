# /// script
# dependencies = ["matplotlib"]
# ///
# E198 chart: compile time per UDF by phase, Codon emits the whole base again (before) or only the new code (after).
# Medians of 10 runs each. Writes emit_filter.png.
import json, os, statistics
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
here = os.path.dirname(os.path.abspath(__file__))
names = ["small", "title", "re", "numpy", "numpy again", "title again", "small again"]
GROUPS = [("stdlib load", ["stdlib load"]), ("parse + type check", ["parse + type check"]), ("Codon IR passes", ["Codon IR passes"]),
          ("LLVM IR", ["LLVM IR"]), ("link", ["link base", "link other", "remove unused"]), ("LLVM O1", ["LLVM O1"]),
          ("bitcode + cleanup", ["Codon bitcode write", "bitcode write", "read bitcode", "NES cleanup", "strip debug info"]),
          ("restore", ["restore"]), ("extend base", ["extend base"])]
COLORS = ["#7f7f7f", "#2f6fd6", "#e8663d", "#1fb589", "#0e7a5a", "#e9a400", "#9ad9c4", "#e77fa6", "#6b52d6", "#cccccc"]
VARIANTS = [("off", "before"), ("on", "after")]
vals = defaultdict(list)
for line in open(os.path.join(here, "runs.jsonl")):
    r = json.loads(line)
    for c in r["compiles"]:
        grouped = {g: sum(c["phases_ms"].get(p, 0) for p in ps) for g, ps in GROUPS}
        grouped["other"] = c["total_ms"] - sum(grouped.values())
        for g, v in grouped.items(): vals[(r["variant"], c["pos"], g)].append(v / 1000)
labels = [g for g, _ in GROUPS] + ["other"]
fig, axes = plt.subplots(1, 2, figsize=(11, 6.2), gridspec_kw={"width_ratios": [1.3, 1]})
ticks, ticklabels = [], []
for ax, limit in zip(axes, (7.0, 1.6)):
    for i, pos in enumerate(range(1, 8)):
        for j, (variant, label) in enumerate(VARIANTS):
            y = -(i * 2.6 + j)
            left = 0
            for g, color in zip(labels, COLORS):
                w = statistics.median(vals[(variant, pos, g)])
                ax.barh(y, w, left=left, height=0.8, color=color, edgecolor="white", linewidth=0.6,
                        label=g if (i == 0 and j == 0) else None, alpha=1.0 if variant == "on" else 0.55)
                left += w
            ax.text(min(left, limit) + 0.02 * limit, y, f"{left:.2f} s" + (" →" if left > limit else ""), va="center", fontsize=7.5)
            if ax is axes[0]:
                ticks.append(y); ticklabels.append(f"{names[pos - 1]}, {label}")
    ax.set_xlim(0, limit * 1.14); ax.set_yticks(ticks, ticklabels, fontsize=7.5)
    ax.set_xlabel("Compile time, median (s)"); ax.grid(axis="x", color="#dddddd"); ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
axes[0].set_title("Full scale", fontsize=9); axes[1].set_title("Zoom to 1.6 s", fontsize=9)
handles, legend_labels = axes[0].get_legend_handles_labels()
fig.legend(handles, legend_labels, fontsize=8, frameon=False, loc="lower center", ncol=5)
fig.suptitle("Codon compile time per UDF in one process: base emitted again (before, light) or only new code (after)", fontsize=10.5)
fig.tight_layout(rect=(0, 0.08, 1, 1)); fig.savefig(os.path.join(here, "emit_filter.png"), dpi=160)
