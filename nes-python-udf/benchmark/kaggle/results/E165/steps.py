# /// script
# dependencies = ["matplotlib", "numpy"]
# ///
# E165: mean time per step of the query, for the windows that a frame of the video path completes: working (run) and waiting (wait).
# Usage: steps.py REPORT_ROOT OUT.png  (REPORT_ROOT/E165_live_{inline,ft,oop}/report/analysis.json)
import json, re, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.colors import LogNorm, LinearSegmentedColormap

STEPS = [  # name, pipelines of INLINE and IN_PROCESS, pipelines of OUT_OF_PROCESS
    ("Video source: decode the frame", ["source"], ["source"]),
    ("Join with the video segments, prepare the image", [2, 3, 4], [2, 3, 4]),
    ("Model: helmet detector, stage 1", [5], [5]),
    ("UDFs: size of the second image", [9], [9, 10, 12, 13, 15]),
    ("Model: detector, stage 2, model S", [10], [16]),
    ("UDFs: helmets of model S", [12], [18, 19, 21, 22, 24]),
    ("Model: detector, stage 2, model M", [13], [25]),
    ("UDFs: helmets of model M", [15], [27, 28, 30]),
    ("Model: field mapper, shared part", [16], [31]),
    ("UDF: boxes for head 1", [18], [33, 34, 36]),
    ("Model: field mapper, head 1", [19], [37]),
    ("UDF: boxes for head 2", [21], [39, 40, 42]),
    ("Model: field mapper, head 2", [22], [43]),
    ("UDFs: pack the results of the frame", [24], [45, 46, 48, 49, 94]),
    ("Join with the player tracking, collect the window", [25, 26], [95, 96]),
    ("Tracking UDF: registration, tracker, assignment", [27], [97, 98, 107]),
    ("Write the result", [28], [108]),
]
RUNS = [("inline", "INLINE\n(Codon), 8 threads"), ("ft", "IN_PROCESS\nfree-threaded, 16"), ("oop", "OUT_OF_PROCESS\nshared memory, 16")]
table = np.zeros((len(STEPS) + 1, 2 * len(RUNS)))
for column, (run, _) in enumerate(RUNS):
    data = json.load(open(f"{sys.argv[1]}/E165_live_{run}/report/analysis.json"))["data"]
    step_of = {p: i for i, (_, worker, processes) in enumerate(STEPS) for p in (processes if run == "oop" else worker)}
    stages, windows = data["stages"], {}
    for chain in data["chains"]:  # the result buffer of a window that was written last stands for it
        if chain[1] not in windows or sum(s[2] for s in chain[5]) > sum(s[2] for s in windows[chain[1]][5]):
            windows[chain[1]] = chain
    video = [c for c in windows.values() if any(re.search(r" P2 ", stages[s[0]]) for s in c[5])]
    for chain in video:
        for stage, node, us in chain[5]:
            name = stages[stage]
            place = int(re.search(r"(\d+)$", data["nodes"][node])[1])
            found = re.search(r" P(\d+)", name)
            key = int(found[1]) if found else "source" if place == 2 else place
            works = bool(re.match(r"exec |dispatch |source fill|model run|UDF process run|UDF calls", name))
            table[step_of[key], 2 * column + (not works)] += us / 1000 / len(video)
    print(f"{run}: {len(video)} of {len(windows)} windows, mean {sum(sum(s[2] for s in c[5]) for c in video) / len(video) / 1000:.1f} ms")
table[-1] = table[:-1].sum(axis=0)
names = [n for n, *_ in STEPS] + ["Sum"]
print(f"{'':52}" + "".join(f"{r:>8} run{'wait':>12}" for r, _ in RUNS))
for name, row in zip(names, table):
    print(f"{name:52}" + "".join(f"{v:12.2f}" for v in row))

colors = LinearSegmentedColormap.from_list("heat", ["#ffffff", "#fbe3d8", "#e9a27f", "#c4552a"])
fig, ax = plt.subplots(figsize=(10.5, 7.6), dpi=160)
ax.imshow(np.maximum(table, .05), cmap=colors, norm=LogNorm(1, 15000), aspect="auto")
for (y, x), value in np.ndenumerate(table):
    text = f"{value:,.0f}" if value >= 100 else f"{value:.1f}" if value >= .1 else "0"
    ax.text(x, y, text, ha="center", va="center", fontsize=10, color="white" if value > 3000 else "#222", fontweight="bold" if y == len(STEPS) else None)
ax.set_yticks(range(len(names)), names, fontsize=10); ax.set_xticks(range(6), ["works", "waits"] * 3, fontsize=10)
ax.xaxis.tick_top(); ax.tick_params(length=0)
for i, (_, label) in enumerate(RUNS):
    ax.text(2 * i + .5, -1.25, label, ha="center", va="bottom", fontsize=10.5, fontweight="bold")
    if i: ax.axvline(2 * i - .5, color="white", lw=5)
ax.axhline(len(STEPS) - .5, color="#444", lw=1)
for spine in ax.spines.values(): spine.set_visible(False)
ax.set_xlabel("Mean milliseconds per window, for the frame that completes the window, live video at 59.94 frames/s", fontsize=9.5, labelpad=10)
fig.savefig(sys.argv[2], bbox_inches="tight")
