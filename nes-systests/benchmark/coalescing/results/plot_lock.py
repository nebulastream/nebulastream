# /// script
# dependencies = ["matplotlib"]
# ///
"""Share of worker cycles in the RangeCoalescer, split into mutex wait, mutex wake and work, at 4 and 16 worker threads."""
import matplotlib.pyplot as plt

threads = ["4 workers", "16 workers"]
parts = {  # percent of worker cycles, from attribution-t4.txt and attribution-t16.txt
    "Work under the lock": ([1.36, 1.85], "#2a78d6"),
    "Mutex wait": ([0.41, 4.42], "#eb6834"),
    "Mutex wake on unlock": ([0.39, 2.43], "#eda100"),
}
INK, MUTED, GRID = "#1a1a19", "#6b6a63", "#e4e3dc"
fig, ax = plt.subplots(figsize=(6.5, 3.9), dpi=200)
left = [0.0, 0.0]
for label, (values, color) in parts.items():
    ax.barh(threads, values, left=left, color=color, label=label, height=0.5, edgecolor="white", linewidth=2)
    left = [l + v for l, v in zip(left, values)]
for y, total in enumerate(left):
    ax.text(total + 0.1, y, f"{total:.1f} %", va="center", color=INK, fontsize=9)
ax.set_xlabel("Share of worker cycles (%)", color=INK)
ax.set_title("Cost of the coalescer, 25 % selective filter", color=INK, fontsize=11, loc="left", pad=24)
ax.invert_yaxis()
ax.grid(True, axis="x", color=GRID, linewidth=0.6)
ax.set_axisbelow(True)
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
for s in ("left", "bottom"):
    ax.spines[s].set_color(MUTED)
ax.tick_params(colors=MUTED)
ax.set_xlim(0, 10.5)
ax.legend(frameon=False, fontsize=8, loc="lower left", bbox_to_anchor=(0, 1.0), ncol=3)
fig.text(0.01, 0.01, "18M Nexmark bids, coalescing delay 1 ms, perf cycles sampling with frame-pointer stacks", color=MUTED, fontsize=7)
fig.tight_layout(rect=(0, 0.04, 1, 1))
fig.savefig("coalescer-lock-share.png")
