# /// script
# dependencies = ["matplotlib", "numpy"]
# ///
# E170: modes.png, the three executions of the UDFs with and without slices (runs of E166 and E170), and settings.png, latency, CPUs and score of all windows
# and slices (E167, E168, the repeat of 15:10:120:2 from E170, scores on all 120 videos from E169). Reads the outputs of ../E167/compare.py and ../E166/steady.txt.
import re
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
INK, MUTED, BLUE, ORANGE = "#222222", "#6b7280", "#3b7dd8", "#d9774f"


def read(path):
    out = {}
    for line in open(path):
        name = line.split("windows |")[0].split()[:-1]
        out["@".join(name)] = [float(re.search(p, line)[1]) for p in (r"frame s: mean +([\d.]+)", r"CPUs +([\d.]+)", r"\| score ([\d.]+)")]
    return out


def clean(ax):
    for s in ("top", "right", "left"): ax.spines[s].set_visible(False)
    ax.tick_params(axis="y", length=0); ax.spines["bottom"].set_color("#c4c9d0"); ax.tick_params(axis="x", colors=MUTED)


runs = read("compare.txt")
WAIT = 119 / 2 / 59.94  # the mean wait of a frame for the end of its window of 120 frames, which steady.txt leaves out
before = {}
for line in open("../E166/steady.txt"):
    if "second pass" in line: before.setdefault(line.split()[0].split("_")[0], []).append(float(re.search(r"mean +([\d.]+)", line)[1]) + WAIT)
cpus = {l.split()[0]: float(re.search(r"CPUs ([\d.]+)", l)[1]) for l in open("../E166/steady.txt") if " mean " in l and "CPUs" in l}
MODES = [("inline", "Inline (Codon)", (1, 2)), ("ft", "In process\n(free-threaded CPython)", (1, 2)), ("oop", "Separate processes\n(CPython, shared memory)", (3, 4))]
fig, axes = plt.subplots(1, 2, figsize=(10, 3.6), dpi=170, sharey=True, gridspec_kw={"width_ratios": [1.5, 1], "wspace": .08})
for y, (mode, label, rounds) in enumerate(MODES):
    now = np.array([runs[f"{mode}_t32_r{r}@30:10:120:1"] for r in rounds])
    for shift, color, latency, used in ((-.19, "#9aa5b1", before[mode], cpus[mode]), (.19, BLUE, now[:, 0], now[:, 1].mean())):
        axes[0].barh(y + shift, np.mean(latency), height=.34, color=color); axes[0].plot(latency, np.full(len(latency), y + shift), "o", color=INK, markeredgecolor="white", markersize=5)
        axes[0].text(max(latency) + .25, y + shift, f"{np.mean(latency):.1f} s", va="center", fontsize=9.5, color=INK)
        axes[1].barh(y + shift, used, height=.34, color=color); axes[1].text(used + .3, y + shift, f"{used:.1f}", va="center", fontsize=9.5, color=INK)
    print(mode, "before", np.round(np.mean(before[mode]), 2), cpus[mode], "slices", now.mean(axis=0).round(4))
axes[0].set_yticks(range(3), [m[1] for m in MODES]); axes[0].invert_yaxis()
axes[0].set_xlabel("Mean latency per frame, in seconds"); axes[1].set_xlabel("CPUs in use"); axes[0].set_xlim(0, 17); axes[1].set_xlim(0, 20)
for ax in axes: clean(ax)
handles = [plt.Rectangle((0, 0), 1, 1, color=c) for c in ("#9aa5b1", BLUE)] + [plt.Line2D([], [], marker="o", color=INK, markeredgecolor="white", linestyle="")]
fig.legend(handles, ["Windows of 120 + 30 frames (16 threads)", "Slices of 30 + 10 frames, combined over 120 (32 threads)", "Single runs"], loc="upper center", bbox_to_anchor=(.45, -.04), ncol=3, frameon=False, fontsize=9)
axes[0].set_title("Live video at 59.94 frames/s, steady state", loc="left", fontsize=10.5); fig.savefig("modes.png", bbox_inches="tight")

rows = read("../E168/compare.txt"); rows["15:10:120:2"] = runs["inline_r1@15:10:120:2"]
full = {l.split()[0][5:].replace("_", ":"): float(l.split()[2]) for l in open("../E169/scores.txt")}


def name(w):
    s, warm, *c = w.split(":")
    return f"{s} + {warm}" + (f", combined over {c[0]}" + (f", {int(c[1]) * int(s)} ahead" if c[1] != "0" else "") if c else "")


order = sorted(rows, key=lambda w: -rows[w][0])
fig, axes = plt.subplots(1, 3, figsize=(11, 5.2), dpi=170, sharey=True, gridspec_kw={"wspace": .08})
for y, w in enumerate(order):
    chosen = w == "30:10:120:1"
    for ax, value, text in ((axes[0], rows[w][0], "{:.1f} s"), (axes[1], rows[w][1], "{:.1f}")):
        ax.barh(y, value, height=.6, color=ORANGE if chosen else BLUE); ax.text(value + .12, y, text.format(value), va="center", fontsize=9, color=INK)
    axes[2].plot(rows[w][2], y, "o", color=ORANGE if chosen else BLUE, markersize=7)
    if w in full: axes[2].plot(full[w], y, "D", color="white", markeredgecolor=ORANGE if chosen else BLUE, markeredgewidth=1.6, markersize=6.5)
axes[0].set_yticks(range(len(order)), [name(w) for w in order]); axes[0].invert_yaxis()
axes[0].get_yticklabels()[order.index("30:10:120:1")].set_fontweight("bold")
for ax, label in zip(axes, ("Mean latency per frame, in seconds", "CPUs in use", "Score")): ax.set_xlabel(label); clean(ax)
axes[0].set_xlim(0, 8.6); axes[1].set_xlim(0, 12.8); axes[1].set_xticks([0, 4, 8, 12]); axes[2].grid(axis="both", color="#e6e9ed", linewidth=.8); axes[2].set_axisbelow(True)
axes[2].legend([plt.Line2D([], [], marker="o", color=BLUE, linestyle="", markersize=7), plt.Line2D([], [], marker="D", color="white", markeredgecolor=BLUE, markeredgewidth=1.6, linestyle="", markersize=6.5)],
               ["24 videos", "All 120 videos"], loc="upper center", bbox_to_anchor=(.5, -.13), ncol=2, frameon=False, fontsize=9)
axes[0].set_title("Frames per slice + warm-up (inline, 16 threads)", loc="left", fontsize=10.5); fig.savefig("settings.png", bbox_inches="tight")
