# /// script
# dependencies = ["matplotlib"]
# ///
# Chart of E192b: change of compile time and of cost per row against the default, per UDF, for membind and huge pages
# (median of 3 passes, each the best of 3 query runs). Writes summary.json and memory_setup_throughput.png.
import glob, json, os, re, statistics
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
here = os.path.dirname(os.path.abspath(__file__))
ns, comp = defaultdict(list), defaultdict(list)
for path in glob.glob(os.path.join(here, "../../../results/E192b-*-p*.jsonl")):
    v = re.search(r"E192b-(\w+)-p\d", path).group(1)
    for line in open(path):
        r = json.loads(line); ns[(v, r["udf"])].append(r["ns_per_row"]); comp[(v, r["udf"])].append(r["compile_ms"])
udfs = sorted({u for _, u in ns})
med = lambda d, v, u: statistics.median(d[(v, u)])
summary = {u: {v: dict(ns_per_row=med(ns, v, u), compile_ms=med(comp, v, u)) for v in ("default", "membind", "thp")} for u in udfs}
json.dump(summary, open(os.path.join(here, "summary.json"), "w"), indent=1)
variants = [("membind", "Memory bound to one NUMA node", "#2f6fd6"), ("thp", "Transparent huge pages (malloc)", "#e8663d")]
fig, axes = plt.subplots(1, 2, figsize=(10, 5), sharey=True)
for ax, (d, title) in zip(axes, [(comp, "Compile time"), (ns, "Cost per row (steady state)")]):
    for i, (v, label, color) in enumerate(variants):
        ys = [len(udfs) - k + (0.2 if i == 0 else -0.2) for k in range(len(udfs))]
        xs = [(med(d, v, u) / med(d, "default", u) - 1) * 100 for u in udfs]
        ax.barh(ys, xs, height=0.36, color=color, label=label)
    ax.axvline(0, color="#444444", linewidth=0.8)
    ax.set_title(title, fontsize=10); ax.set_xlabel("Change against default (%)")
    ax.set_xlim(-22, 6); ax.grid(axis="x", color="#dddddd"); ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
axes[0].set_yticks([len(udfs) - k for k in range(len(udfs))], udfs, fontsize=8)
axes[1].legend(fontsize=8, frameon=False, loc="lower left")
fig.suptitle("Codon UDFs of UDFBench, one worker thread: memory setup against default", fontsize=11)
fig.tight_layout(); fig.savefig(os.path.join(here, "memory_setup_throughput.png"), dpi=160)
