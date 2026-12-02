# /// script
# dependencies = ["matplotlib"]
# ///
# What the shared launch thread does over a run: setup work (trt-events-*.csv) of the mappers and the detectors, and the rest of its
# CPU time (launch_cpu.csv of sample_launch.sh), per 30 s, in percent of one core.
# Usage: uv run plot_m5_launch_timeline.py TRACE_DIR LAUNCH_CPU_CSV OUT.png
import collections, csv, glob, os, sys, time
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
trace, cpu_file, out = sys.argv[1:4]
W = 30
offset = time.time() - time.clock_gettime(time.CLOCK_MONOTONIC)
events = [(float(r["time"]), os.path.basename(p).split("-")[2].split(".")[0], float(r["ms"]))
          for p in glob.glob(os.path.join(trace, "trt-events-*.csv")) for r in csv.DictReader(open(p))]
start = min(t for t, _, _ in events)
setup = collections.defaultdict(collections.Counter)
for t, model, ms in events:
    setup["mapper" if model == "mapper" else "det"][int((t - start) // W)] += ms / W / 10
cpu = collections.defaultdict(list)
for r in csv.DictReader(open(cpu_file)):
    b = int((float(r["time"]) - offset - start) // W)
    if b >= 0: cpu[b].append(100 * float(r["launch_cpu"]))
bins = sorted(b for b in cpu if len(cpu[b]) > W // 2)
x = [(b + 0.5) * W / 60 for b in bins]
mapper = [setup["mapper"][b] for b in bins]; det = [setup["det"][b] for b in bins]
rest = [max(0, sum(cpu[b]) / len(cpu[b]) - m - d) for b, m, d in zip(bins, mapper, det)]
fig, ax = plt.subplots(figsize=(9, 4.2), dpi=150)
base = [0] * len(bins)
for values, color, label in ((rest, "#2a78d6", "Copies, launches, polling"), (det, "#eda100", "Setup of new shapes: detectors"), (mapper, "#e34948", "Setup of new shapes: mappers")):
    ax.bar(x, values, width=0.9 * W / 60, bottom=base, color=color, label=label, edgecolor="white", linewidth=0.8)
    base = [a + b for a, b in zip(base, values)]
ax.set_ylim(0, 110); ax.set_xlabel("Minutes since the first model call"); ax.set_ylabel("Launch thread, % of one core")
ax.set_title("Setup of new input shapes ends after the first minutes; the copies stay", loc="left", fontsize=11)
for side in ("top", "right"): ax.spines[side].set_visible(False)
ax.grid(axis="y", color="#dddddd", linewidth=0.6); ax.set_axisbelow(True); ax.legend(frameon=False, loc="upper right", fontsize=9)
fig.tight_layout(); fig.savefig(out)
