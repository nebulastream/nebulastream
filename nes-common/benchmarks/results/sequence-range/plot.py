# /// script
# dependencies = ["matplotlib", "pandas"]
# ///
"""Charts of the sequence-range benchmark: time per sequence number and longest single emplace, by range width."""
import sys

import matplotlib.pyplot as plt
import pandas as pd

csv, out_prefix = sys.argv[1], sys.argv[2]
data = pd.read_csv(csv)
stats = data.groupby(["threads", "width"]).agg(["median", "min", "max"]).reset_index()

COLORS = {1: "#2a78d6", 4: "#eb6834"}
INK, MUTED, GRID = "#1a1a19", "#6b6a63", "#e4e3dc"


def chart(metric, ylabel, title, path, logy):
    fig, ax = plt.subplots(figsize=(7, 4.2), dpi=200)
    for threads, color in COLORS.items():
        s = stats[stats.threads == threads]
        med = s[(metric, "median")]
        ax.fill_between(s.width, s[(metric, "min")], s[(metric, "max")], color=color, alpha=0.15, linewidth=0)
        ax.plot(s.width, med, color=color, linewidth=2, marker="o", markersize=5,
                label=f"{threads} thread{'s' if threads > 1 else ''}")
        ax.annotate(f"{threads} thr.", (s.width.iloc[-1], med.iloc[-1]), xytext=(6, 0),
                    textcoords="offset points", color=INK, fontsize=8, va="center")
    ax.set_xscale("log", base=2)
    if logy:
        ax.set_yscale("log")
    ax.set_xlabel("Sequence numbers per buffer (range width)", color=INK)
    ax.set_ylabel(ylabel, color=INK)
    ax.set_title(title, color=INK, fontsize=11, loc="left")
    ax.grid(True, color=GRID, linewidth=0.6)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    for spine in ("left", "bottom"):
        ax.spines[spine].set_color(MUTED)
    ax.tick_params(colors=MUTED)
    ax.legend(frameon=False, fontsize=8)
    fig.text(0.01, 0.01, "2M sequence numbers, median of 5 runs, band = min to max", color=MUTED, fontsize=7)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(path)


chart("ns_per_sequence", "ns per sequence number", "Watermark tracking cost per sequence number",
      f"{out_prefix}-per-sequence.png", logy=True)
chart("max_call_us", "µs (longest single emplace)", "Longest single watermark update",
      f"{out_prefix}-max-call.png", logy=True)
