# /// script
# dependencies = ["matplotlib", "numpy"]
# ///
# E165: the steps of steps.txt as a waterfall per UDF execution, each step starting where the one before it ended. Usage: waterfall.py steps.txt OUT.png
import sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt

rows = [(l[:52].strip(), [float(v) for v in l[52:].split()]) for l in open(sys.argv[1]).read().splitlines()[4:]]
rows = [r for r in rows if r[0] != "Sum"]
RUNS = [("Inline (Codon), 8 threads", 450), ("In process (free-threaded CPython), 16 threads", 450), ("Separate processes (CPython, shared memory), 16 threads", 2400)]
KINDS = {"Video": ("Video source", "#d9a23a"), "Model": ("Model on the GPU", "#b84a86"), "UDF": ("UDFs", "#2f8f6b"), "Tracking": ("Tracking UDF", "#d9774f")}
kind = lambda name: next((v for k, v in KINDS.items() if name.startswith(k)), ("Other operators", "#3b7dd8"))
WAIT = "#cfcdc6"
fig, axes = plt.subplots(4, 1, figsize=(11, 18), dpi=130, gridspec_kw={"height_ratios": [1.5, 6, 6, 6], "hspace": .3})

top = axes[0]  # the whole latency, to scale
for y, (run, _) in enumerate(RUNS):
    before = sum(sum(v[2 * y:2 * y + 2]) for n, v in rows if not n.startswith("Tracking")) / 1000
    track = next(sum(v[2 * y:2 * y + 2]) for n, v in rows if n.startswith("Tracking")) / 1000
    top.barh(y, before, color="#3b7dd8", height=.6); top.barh(y, track, left=before, color=KINDS["Tracking"][1], height=.6)
    top.text(before + track + .1, y, f"{before:.1f} s + {track:.1f} s", va="center", fontsize=10)
top.set_yticks(range(3), [r.split(" (")[0] for r, _ in RUNS]); top.invert_yaxis(); top.set_xlim(0, 16)
top.set_title("The whole latency, to scale: all steps before the tracking (blue), then the tracking UDF (orange), in seconds", loc="left", fontsize=11, fontweight="bold")

for column, (ax, (run, limit)) in enumerate(zip(axes[1:], RUNS)):
    at = 0.0
    for y, (name, values) in enumerate(rows):
        work, wait = values[2 * column:2 * column + 2]
        color = kind(name)[1]
        ax.axhline(y, color="#eeece6", lw=.8, zorder=0)
        if at < limit:
            ax.plot([at, at], [y - 1 + .35, y - .35] if y else [y, y], color="#999", lw=.7, zorder=1)
        ax.barh(y, min(wait, max(limit - at, 0)), left=min(at, limit), color=WAIT, height=.7, zorder=2)
        ax.barh(y, min(work, max(limit - at - wait, 0)), left=min(at + wait, limit), color=color, height=.7, zorder=2)
        end = at + wait + work
        if end > limit * 1.01:
            if at < limit:
                ax.annotate("", (limit * 1.03, y), (limit * .985, y), arrowprops={"arrowstyle": "-|>", "color": color, "lw": 2}, annotation_clip=False)
                ax.text(limit * .97, y, f"{(work + wait) / 1000:.1f} s", ha="right", va="center", color="white", fontweight="bold", fontsize=10, zorder=3)
            else:
                ax.text(limit * .97, y, "after the tracking, 0.1 ms", ha="right", va="center", fontsize=8.5, color="#777")
        else:
            label = f"{work + wait:.0f} ms" if work + wait >= 1 else "<1 ms"
            ax.text(end + limit * .006, y, label, va="center", fontsize=9, color="#333", zorder=3)
        at = end
    ax.set_yticks(range(len(rows)), [n for n, _ in rows], fontsize=9.5); ax.set_ylim(len(rows) - .4, -.7); ax.set_xlim(0, limit)
    ax.set_title(run, loc="left", fontsize=11, fontweight="bold")
    ax.set_xlabel(f"Milliseconds since the query read the frame (axis ends at {limit:,})", fontsize=9.5)
for ax in axes:
    for s in ("top", "right", "left"): ax.spines[s].set_visible(False)
    ax.tick_params(axis="y", length=0)
legend = [("Waiting", WAIT)] + list(KINDS.values()) + [("Other operators", "#3b7dd8")]
axes[1].legend([plt.Rectangle((0, 0), 1, 1, color=c) for _, c in legend], [n for n, _ in legend], loc="upper right", fontsize=9, frameon=True, framealpha=1, edgecolor="#ddd")
fig.savefig(sys.argv[2], bbox_inches="tight")
