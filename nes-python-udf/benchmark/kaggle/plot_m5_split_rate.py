# /// script
# dependencies = ["matplotlib"]
# ///
# Frames per second of two runs over the same input, by position in the input (per STEP frames), from the traces of their last mappers.
# Usage: uv run plot_m5_split_rate.py FULL_TRACE_DIR SPLIT_TRACE_DIR OUT.png
import csv, glob, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
STEP = 2000
def ends(directory):
    runs = [sorted(float(r["end"]) for r in csv.DictReader(open(f)) if r["kind"] == "infer" and int(r["rows"]) > 0)
            for f in glob.glob(directory + "/mapper-*.csv") + glob.glob(directory + "/head*.csv")]
    return max(runs, key=lambda e: e[-1])
fig, ax = plt.subplots(figsize=(9, 4), dpi=150)
for directory, label, color in ((sys.argv[1], "Full mapper, three times per frame", "#eda100"), (sys.argv[2], "Shared image part once per frame", "#2a78d6")):
    e = ends(directory); x = range(0, len(e) - STEP, STEP); y = [STEP / (e[i + STEP] - e[i]) for i in x]
    ax.plot([(i + STEP / 2) / 1000 for i in x], y, color=color, linewidth=2, marker="o", markersize=4, label=label)
ax.axhline(59.94, color="#777777", linewidth=1, linestyle="--"); ax.text(0.3, 61, "Video rate", color="#555555", fontsize=9)
ax.axvspan(0, 12, color="#f2f2f2", zorder=0); ax.text(6, 4, "Setup of input shapes", ha="center", color="#555555", fontsize=9)
ax.set_xlim(0, 52.5); ax.set_ylim(0, 85); ax.set_xlabel("Position in the input (thousand frames)"); ax.set_ylabel("Frames per second")
ax.set_title("Computing the mapper's image part once lifts the pipeline above the video rate on average", loc="left", fontsize=11)
for side in ("top", "right"): ax.spines[side].set_visible(False)
ax.grid(axis="y", color="#dddddd", linewidth=0.6); ax.set_axisbelow(True); ax.legend(frameon=False, loc="lower right", fontsize=9)
fig.tight_layout(); fig.savefig(sys.argv[3])
