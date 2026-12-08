# /// script
# dependencies = ["matplotlib"]
# ///
"""E180 chart: cost per row of log_10 and converttoeuro on charges_big, per row and vectorized (pandas), in NES and PyFlink. NES: mean
of the two repeats (repeat_*.jsonl, 5 rounds each); Flink: flink.jsonl (2 rounds); baselines without a UDF as lines. Usage: uv run chart.py"""
import glob
import json
import os
import statistics

import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
NES = [("NES INLINE (Codon)", "codon_4k", "#1f3f80"), ("NES IN_PROCESS, per row (4 KB)", "row_ip_4k", "#7fb2f0"),
       ("NES IN_PROCESS, per row (72 KB)", "row_ip_72k", "#4a8fe0"), ("NES IN_PROCESS, pandas (72 KB, ~1,000 rows/call)", "pandas_ip_72k", "#1f5fb0"),
       ("NES OUT_OF_PROCESS, per row (4 KB)", "row_oop_4k", "#b9e3c6"), ("NES OUT_OF_PROCESS, per row (72 KB)", "row_oop_72k", "#5cbf7d"),
       ("NES OUT_OF_PROCESS, pandas (72 KB)", "pandas_oop_72k", "#2a8a4a")]
# No "Flink thread, pandas": PyFlink runs Pandas UDFs in process mode also when thread mode is set (see LOG_ENTRY.md).
FLINK = [("Flink thread, per row", ("thread", "flink"), "#f2b880"),
         ("Flink process, per row", ("process", "flink"), "#e8a0a0"), ("Flink process, pandas (1,000 rows/batch)", ("process", "flink-pandas"), "#c0392b")]
UDFS = ["log_10", "converttoeuro"]

values = {}
for name, key, _ in NES:
    for udf in UDFS:
        runs = []
        for file in glob.glob(os.path.join(HERE, f"repeat_{key}_[12].jsonl")):
            runs += [json.loads(line)["ns_per_row"] / 1000 for line in open(file) if json.loads(line)["udf"] == udf]
        values[(name, udf)] = statistics.mean(runs)
for line in open(os.path.join(HERE, "flink.jsonl")):
    record = json.loads(line)
    for name, key, _ in FLINK:
        if (record["mode"], record["engine"]) == key:
            values[(name, record["udf"])] = record["ns_per_row"] / 1000
nes_base = [json.loads(line)["ns_per_row"] / 1000 for file in glob.glob(os.path.join(HERE, "repeat_baseline_*.jsonl")) for line in open(file)
            if json.loads(line).get("ns_per_row") is not None]
flink_base = [json.loads(line)["ns_per_row"] / 1000 for line in open(os.path.join(HERE, "flink_baseline.jsonl")) if json.loads(line)["rounds"] == 5]

variants = NES + [(n, k, c) for n, k, c in FLINK]
fig, ax = plt.subplots(figsize=(14, 6))
width = 0.8 / len(variants)
for i, (name, _, color) in enumerate(variants):
    xs = [k + (i - len(variants) / 2 + 0.5) * width for k in range(len(UDFS))]
    ax.bar(xs, [values[(name, u)] for u in UDFS], width=width, color=color, label=name, edgecolor="white", linewidth=0.5)
ax.axhspan(min(nes_base), max(nes_base), color="#1f5fb0", alpha=0.15, label=f"NES without UDF ({min(nes_base):.2f}-{max(nes_base):.2f} µs)")
ax.axhspan(min(flink_base), max(flink_base), color="#e07b39", alpha=0.15, label=f"Flink without UDF ({min(flink_base):.2f}-{max(flink_base):.2f} µs)")
ax.set_xticks(range(len(UDFS)))
ax.set_xticklabels(UDFS)
ax.set_ylabel("cost per row (µs; x10 minus tiny data)")
ax.set_title("Numeric UDFBench UDFs on charges_big (44,800 / 448,000 rows), per row and vectorized: NES and PyFlink, CPUs 8-15")
ax.legend(fontsize=8, frameon=False, ncol=2, loc="upper left")
ax.grid(axis="y", color="#dddddd")
ax.set_axisbelow(True)
ax.spines[["top", "right"]].set_visible(False)
fig.tight_layout()
fig.savefig(os.path.join(HERE, "numeric_cost_per_row.png"), dpi=110)
for udf in UDFS:
    print(udf, " ".join(f"{name}: {values[(name, udf)]:.3f}" for name, _, _ in variants))
