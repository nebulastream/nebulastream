# /// script
# dependencies = ["matplotlib"]
# ///
import json, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
rows = {l.split()[0]: json.loads(l.split("PARTS ")[1]) for l in open("results/E165/parts.txt")}
names = {"inline": "Inline (Codon)", "ft": "In process\n(free-threaded CPython)", "oop": "Separate processes\n(CPython, shared memory)"}
parts = [("late", "Frame waits before the query reads it", "#b9b7b0"), ("rest", "Decoding, models and other operators", "#3b7dd8"), ("tracking", "Tracking UDF", "#d9774f")]
fig, ax = plt.subplots(figsize=(8, 3.6), dpi=170)
for y, key in enumerate(reversed(names)):
    left = 0
    for part, _, color in parts:
        v = rows[key][part]; ax.barh(y, v, left=left, color=color, height=.55, edgecolor="white", linewidth=1.5)
        if v > 1: ax.text(left + v / 2, y, f"{v:.1f}", ha="center", va="center", color="white" if part != "late" else "#333", fontsize=10)
        left += v
    ax.text(left + .2, y, f"{left:.1f} s", va="center", fontsize=11, fontweight="bold")
ax.set_yticks(range(3), list(reversed(names.values()))); ax.set_xlabel("Mean latency per window, in seconds"); ax.set_xlim(0, max(r["total"] for r in rows.values()) * 1.12)
ax.set_title("Live video at 59.94 frames/s: from the last frame of a window to its result", loc="left", fontsize=11)
ax.legend([plt.Rectangle((0, 0), 1, 1, color=c) for *_, c in parts], [n for _, n, _ in parts], loc="upper center", bbox_to_anchor=(.42, -.2), ncol=3, frameon=False, fontsize=9)
for s in ("top", "right", "left"): ax.spines[s].set_visible(False)
ax.tick_params(axis="y", length=0); fig.savefig("results/E165/latency.png", bbox_inches="tight")
