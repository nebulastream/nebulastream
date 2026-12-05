# /// script
# dependencies = ["matplotlib", "numpy"]
# ///
# E171 (from E166/steady.py): latency per window in the second pass of the live video, from when the last frame of the window is due (its packet) until the result is
# written. Uses windows_*.json of lateness.py. Prints each round, then the mean and the range over the rounds, and draws steady.png.
# Usage: steady.py TRACES ROUND [ROUND ...]
import csv, json, re, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
SECOND = 11102 + 150  # the first window of the second pass holds frames of that pass only
RUNS = [("l_original", "Old query: one INLINE aggregate (Codon)", "exec P27"), ("l_inline", "Rewritten: INLINE (Codon)", "exec P27"), ("l_oop", "Rewritten: separate processes (CPython, shared memory)", "UDF process run P98"), ("l_ft", "Rewritten: in process (free-threaded CPython)", "UDF calls P27")]
NAMES = ["mean", "p50", "p90", "p99", "max", "late", "other steps", "tracking", "CPUs"]


def cpus(run):
    rows = list(csv.DictReader(open(f"/data-ssd/lukas/kaggle-nfl/m5/results/samples_E171_{run}.csv"))); end = float(rows[-1]["seconds"])
    a, b = (min(rows, key=lambda x: abs(float(x["seconds"]) - end + before)) for before in (190, 30))
    used = lambda x: float(x["worker_cpu_s"]) + float(x["children_cpu_s"])
    return (used(b) - used(a)) / (float(b["seconds"]) - float(a["seconds"]))


def evaluate(run, tracking):
    data = json.load(open(f"{sys.argv[1]}/E171_{run}/report/analysis.json"))["data"]; late = json.load(open(f"windows_{run}.json")); stages, windows = data["stages"], {}
    for chain in data["chains"]:
        if chain[1] not in windows or sum(s[2] for s in chain[5]) > sum(s[2] for s in windows[chain[1]][5]): windows[chain[1]] = chain
    parts = {False: [], True: []}
    for start, chain in windows.items():
        if str(start) not in late: continue
        frame, behind, _ = late[str(start)]
        track = sum(s[2] for s in chain[5] if re.search(tracking + r"\b", stages[s[0]])) / 1e6
        parts[frame >= SECOND].append((max(behind, 0), sum(s[2] for s in chain[5]) / 1e6 - track, track))
    for second, name in ((False, "first pass"), (True, "second pass")):
        p = np.array(parts[second]); total = p.sum(axis=1)
        print(f"{run:10} {name:12} {len(p):4} windows | total s: mean {total.mean():5.2f} p50 {np.median(total):5.2f} p90 {np.percentile(total, 90):5.2f} p99 {np.percentile(total, 99):5.2f} max {total.max():5.2f}"
              f" | mean s: late {p[:, 0].mean():5.3f}, other steps {p[:, 1].mean():5.3f}, tracking {p[:, 2].mean():5.2f} | median ms: late {np.median(p[:, 0]) * 1e3:4.0f}, other steps {np.median(p[:, 1]) * 1e3:4.0f} | late over 0.5 s: {np.sum(p[:, 0] > .5)}")
    return [total.mean(), np.median(total), np.percentile(total, 90), np.percentile(total, 99), total.max(), *p.mean(axis=0), cpus(run)]


rounds = [int(x) for x in sys.argv[2:]] or [1]
results = {run: np.array([evaluate(run + f"_r{r}", tracking) for r in rounds]) for run, _, tracking in RUNS}
print(f"\nSecond pass, mean over {len(rounds)} rounds (lowest - highest round)")
for run, r in results.items():
    print(f"{run:7} " + " | ".join(f"{n} {r[:, i].mean():.2f} ({r[:, i].min():.2f} - {r[:, i].max():.2f})" for i, n in enumerate(NAMES)))
fig, ax = plt.subplots(figsize=(8.5, 3.2), dpi=170)
for y, (run, label, _) in enumerate(RUNS):
    r = results[run]; other, track = (r[:, 5] + r[:, 6]).mean(), r[:, 7].mean()
    ax.barh(y, other, color="#3b7dd8", height=.55); ax.barh(y, track, left=other, color="#d9774f", height=.55)
    ax.plot(r[:, 0], np.full(len(r), y), "o", color="#222222", markeredgecolor="white", markersize=6, clip_on=False)
    ax.text(max(other + track, r[:, 0].max()) + .3, y, f"{other + track:.1f} s", va="center", fontsize=10)
ax.set_yticks(range(len(RUNS)), [r[1] for r in RUNS]); ax.invert_yaxis(); ax.set_xlim(0, max(r[:, 0].max() for r in results.values()) * 1.18)
ax.set_xlabel("Mean latency per window in the steady state, in seconds"); ax.set_title("Live video at 59.94 frames/s: from the last frame of a window to its result", loc="left", fontsize=10.5)
handles = [plt.Rectangle((0, 0), 1, 1, color=c) for c in ("#3b7dd8", "#d9774f")] + [plt.Line2D([], [], marker="o", color="#222222", markeredgecolor="white", linestyle="")]
ax.legend(handles, ["Video decoding, models and all other steps", "Tracking UDF", "Single runs"], loc="upper center", bbox_to_anchor=(.35, -.22), ncol=3, frameon=False, fontsize=9)
for s in ("top", "right", "left"): ax.spines[s].set_visible(False)
ax.tick_params(axis="y", length=0); fig.savefig("steady.png", bbox_inches="tight")
