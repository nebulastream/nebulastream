# /// script
# dependencies = ["matplotlib"]
# ///
# Phase chart of the 7 compiles in one process, medians of the 10 runs of variant on (only new code emitted). Writes phases_on.png.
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
vals = defaultdict(list)
for line in open(os.path.join(here, "runs.jsonl")):
    r = json.loads(line)
    if r["variant"] != "on": continue
    for c in r["compiles"]:
        grouped = {g: sum(c["phases_ms"].get(p, 0) for p in ps) for g, ps in GROUPS}
        grouped["other"] = c["total_ms"] - sum(grouped.values())
        for g, v in grouped.items(): vals[(c["pos"], g)].append(v / 1000)
labels = [g for g, _ in GROUPS] + ["other"]
fig, axes = plt.subplots(1, 2, figsize=(11, 4.8), gridspec_kw={"width_ratios": [1.3, 1]})
for ax, limit in zip(axes, (7.0, 1.6)):
    for y, pos in enumerate(range(1, 8)):
        left = 0
        for g, color in zip(labels, COLORS):
            w = statistics.median(vals[(pos, g)])
            ax.barh(-y, w, left=left, height=0.6, color=color, edgecolor="white", linewidth=0.6, label=g if y == 0 else None)
            left += w
        total = left
        ax.text(min(total, limit) + 0.02 * limit, -y, f"{total:.2f} s" + (" →" if total > limit else ""), va="center", fontsize=8)
    ax.set_xlim(0, limit * 1.12); ax.set_yticks([-y for y in range(7)], names, fontsize=8)
    ax.set_xlabel("Compile time, median (s)"); ax.grid(axis="x", color="#dddddd"); ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
axes[0].set_title("Full scale", fontsize=9); axes[1].set_title("Zoom to 1.6 s", fontsize=9)
handles, legend_labels = axes[0].get_legend_handles_labels()
fig.legend(handles, legend_labels, fontsize=8, frameon=False, loc="lower center", ncol=5)
fig.suptitle("Codon compile time per UDF in one process, by phase (only new code emitted, memory bound to one NUMA node)", fontsize=11)
fig.tight_layout(rect=(0, 0.11, 1, 1)); fig.savefig(os.path.join(here, "phases_on.png"), dpi=160)
