# /// script
# dependencies = ["matplotlib"]
# ///
# E168: how the frames of the live video go into windows and through the tracking UDF, to scale: today (120 + 30 frames) and with slices (30:10:120:1).
# The durations are the measured means of E167 and E168. Draws how_it_works.png.
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
FPS, OTHER = 60, .15
WARM, KEPT, MINE, FIT, COMBINE, INK = "#d3dae2", "#8fb5e8", "#1f5fbf", "#e3a184", "#2f8f63", "#333333"
fig, (a, b, c) = plt.subplots(3, 1, figsize=(11, 10.4), dpi=160, gridspec_kw={"height_ratios": [3, 6, 3.6], "hspace": .42})


def bar(ax, y, start, end, color, text="", ink="white", h=.62, **k):
    ax.barh(y, end - start, left=start, height=h, color=color, edgecolor="white", linewidth=1.2, **k)
    if text: ax.text((start + end) / 2, y, text, ha="center", va="center", fontsize=9, color=ink)


# Today
for y, k in enumerate((0, 1, 2)):
    s, e = k * 2, (k + 1) * 2
    bar(a, y, s - .5, s, WARM); bar(a, y, s, e, KEPT)
    if k == 1: bar(a, y, 2, 2.5, MINE)
    bar(a, y, e + OTHER, min(e + OTHER + 6.03, 11.6), FIT, "fit, track and vote: 150 frames, one after the other, 6 s" if k < 2 else "6 s", INK)
    a.text(-.65, y, f"window {k + 1}", ha="right", va="center", fontsize=9.5, color=INK)
end = 4 + OTHER + 6.03
a.plot([end, end], [.6, 1.4], color=MINE, lw=2.5); a.text(end + .08, 1, f"result\nat {end:.1f} s", va="center", fontsize=9.5, color=MINE, fontweight="bold")
a.set_ylim(2.6, -.6); a.set_title("Today: windows of 120 frames + 30 warm-up, one thread per window", loc="left", fontsize=12, fontweight="bold")
# Slices
fit = 2.25; done = 3 + OTHER + fit
for y, k in enumerate(range(2, 6)):
    s, e = k * .5, k * .5 + .5; f = e + OTHER + fit
    bar(b, y, s - 10 / FPS, s, WARM); bar(b, y, s, e, MINE if k == 4 else KEPT)
    bar(b, y, e + OTHER, f, FIT, "fit: 40 frames, 2.2 s", INK)
    b.text(-.65, y, f"slice {k}", ha="right", va="center", fontsize=9.5, color=INK)
    if k < 5: b.plot([f + .04, done + .035], [y, y], color=COMBINE, lw=1.4)
b.plot([done + .035] * 2, [0, 4.1], color=COMBINE, lw=1.4)
bar(b, 4.4, done, done + .07, COMBINE)
b.text(-.65, 4.4, "combine\nslices 2 to 5", ha="right", va="center", fontsize=9.5, color=INK)
b.text(done + .2, 4.4, f"result of slice 4 at {done + .07:.1f} s", fontsize=9.5, color=MINE, fontweight="bold", va="center")
b.text(done + .2, 2, "The slices are fitted at the same time, on different\nthreads. When the last one is ready, the cheap step\nfollows each box through all 120 frames and\nvotes for its player: 0.07 s.", fontsize=9.5, color=INK, va="center")
b.set_ylim(5, -.6); b.set_title("With slices: 30 frames + 10 warm-up, fitted in parallel, then combined", loc="left", fontsize=12, fontweight="bold")
for ax in (a, b):
    ax.set_yticks([]); ax.set_xlim(-.6, 11.6); ax.set_xticks(range(0, 12)); ax.tick_params(length=0); ax.grid(axis="x", color="#e8e8e8", lw=.8); ax.set_axisbelow(True)
    ax.set_xlabel("Time in the live video, in seconds", fontsize=9.5)
# Which slices a combining window takes
for y, first in enumerate((1, 2, 3)):
    for k in range(first, first + 4):
        own = k == first + 2
        bar(c, y, k, k + 1, MINE if own else KEPT, f"slice {k}" + ("\nresult" if own else ""), "white" if own else INK)
    c.text(.9, y, f"combine {first} to {first + 3}", ha="right", va="center", fontsize=9.5, color=INK)
c.text(7.25, 1, "Each window moves on by one slice\nand gives the result of one slice.\nThat slice has 60 frames before it and\n30 after it (the look-ahead) to help.", fontsize=9.5, color=INK, va="center")
c.set_ylim(2.6, -.6); c.set_xlim(.4, 10.6); c.set_xticks([]); c.set_yticks([]); c.set_title("Which slices each combining window takes (4 × 30 = 120 frames)", loc="left", fontsize=12, fontweight="bold")
for ax in (a, b, c):
    for s in ("top", "right", "left", "bottom"): ax.spines[s].set_visible(False)
fig.legend([Patch(color=x) for x in (WARM, KEPT, MINE, FIT, COMBINE)], ["Warm-up frames (no result)", "Frames", "Frames that get the result shown", "Expensive: fit helmets to player positions", "Cheap: track and vote"],
           loc="lower center", ncol=3, frameon=False, fontsize=9.5, bbox_to_anchor=(.5, .03))
fig.savefig("how_it_works.png", bbox_inches="tight", facecolor="white")
