# /// script
# dependencies = ["matplotlib", "pandas"]
# ///
"""Charts of the mutex vs spin lock A/B: coalescer share of worker cycles, and process cycles per run."""
import matplotlib.pyplot as plt
import pandas as pd

INK, MUTED, GRID = "#1a1a19", "#6b6a63", "#e4e3dc"
BLUE, ORANGE, YELLOW = "#2a78d6", "#eb6834", "#eda100"


def style(ax):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(MUTED)
    ax.tick_params(colors=MUTED)
    ax.set_axisbelow(True)


# 1: coalescer share at 16 workers (attribution-t16.txt, attribution-t16-spin.txt)
rows = ["std::mutex", "Spin lock"]
parts = {"Work under the lock": ([1.85, 2.06], BLUE), "Lock wait": ([4.42, 0.0], ORANGE), "Futex wake": ([2.43, 0.27], YELLOW)}
fig, ax = plt.subplots(figsize=(6.5, 3.2), dpi=200)
left = [0.0, 0.0]
for label, (values, color) in parts.items():
    ax.barh(rows, values, left=left, color=color, label=label, height=0.5, edgecolor="white", linewidth=2)
    left = [l + v for l, v in zip(left, values)]
for y, total in enumerate(left):
    ax.text(total + 0.1, y, f"{total:.1f} %", va="center", color=INK, fontsize=9)
ax.invert_yaxis()
ax.set_xlim(0, 10.5)
ax.set_xlabel("Share of worker cycles in the coalescer (%)", color=INK)
ax.set_title("Coalescer cost at 16 workers, by lock", color=INK, fontsize=11, loc="left", pad=24)
ax.legend(frameon=False, fontsize=8, loc="lower left", bbox_to_anchor=(0, 1.0), ncol=3)
ax.grid(True, axis="x", color=GRID, linewidth=0.6)
style(ax)
fig.text(0.01, 0.01, "25 % filter over 18M Nexmark bids, delay 1 ms, perf cycles sampling", color=MUTED, fontsize=7)
fig.tight_layout(rect=(0, 0.05, 1, 1))
fig.savefig("spin-lock-share.png")

# 2: process cycles per run, median with min-max
data = pd.read_csv("lock-ab.csv")
data["gcycles"] = data.cycles / 1e9
fig, ax = plt.subplots(figsize=(6.5, 3.4), dpi=200)
labels = {"mutex": "std::mutex", "spin": "Spin lock"}
colors = {"mutex": BLUE, "spin": ORANGE}
for i, threads in enumerate([4, 16]):
    for j, variant in enumerate(["mutex", "spin"]):
        s = data[(data.threads == threads) & (data.variant == variant)].gcycles
        x = i + (j - 0.5) * 0.3
        ax.errorbar(x, s.median(), yerr=[[s.median() - s.min()], [s.max() - s.median()]], fmt="o", color=colors[variant],
                    markersize=7, capsize=4, linewidth=2, label=labels[variant] if i == 0 else None)
        ax.text(x + 0.05, s.median(), f"{s.median():.1f}", va="center", color=INK, fontsize=8)
ax.set_xticks([0, 1], ["4 workers", "16 workers"])
ax.set_xlim(-0.6, 1.6)
ax.set_ylabel("Cycles of the whole run (billions)", color=INK)
ax.set_title("Total cycles per run, median and min to max of 10", color=INK, fontsize=11, loc="left")
ax.grid(True, axis="y", color=GRID, linewidth=0.6)
ax.legend(frameon=False, fontsize=8)
style(ax)
fig.tight_layout()
fig.savefig("spin-lock-cycles.png")
