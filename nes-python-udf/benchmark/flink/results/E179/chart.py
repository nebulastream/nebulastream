# /// script
# dependencies = ["matplotlib"]
# ///
"""E179 chart: cost per row of four UDFBench UDFs, per row and vectorized (pandas), in NES and PyFlink. Usage: uv run chart.py"""
import json
import os

import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
VARIANTS = [("NES IN_PROCESS, per row (4 KB buffers)", "nes", "row_ip_4k", "#7fb2f0"),
            ("NES IN_PROCESS, per row (320 KB)", "nes", "row_ip_320k", "#4a8fe0"),
            ("NES IN_PROCESS, pandas (320 KB, ~1,000 rows/call)", "nes", "pandas_ip_320k", "#1f5fb0"),
            ("NES OUT_OF_PROCESS, per row (4 KB)", "nes", "row_oop_4k", "#b9e3c6"),
            ("NES OUT_OF_PROCESS, per row (320 KB)", "nes", "row_oop_320k", "#5cbf7d"),
            ("NES OUT_OF_PROCESS, pandas (320 KB)", "nes", "pandas_oop_320k", "#2a8a4a"),
            ("Flink thread, per row", "flink", ("thread", "flink"), "#f2b880"),
            # No "Flink thread, pandas": PyFlink runs Pandas UDFs in process mode also when thread mode is set (see LOG_ENTRY.md).
            ("Flink process, per row", "flink", ("process", "flink"), "#e8a0a0"),
            ("Flink process, pandas (1,000 rows/batch)", "flink", ("process", "flink-pandas"), "#c0392b")]
UDFS = ["lowerize", "extractyear", "extractmonth", "extractday"]


def load():
    values = {}
    for name, system, key, _ in VARIANTS:
        if system == "nes":
            for line in open(os.path.join(HERE, f"nes_{key}.jsonl")):
                record = json.loads(line)
                values[(name, record["udf"])] = record["ns_per_row"] / 1000
        else:
            for line in open(os.path.join(HERE, "flink.jsonl")):
                record = json.loads(line)
                if (record["mode"], record["engine"]) == key:
                    values[(name, record["udf"])] = record["ns_per_row"] / 1000
    return values


values = load()
fig, ax = plt.subplots(figsize=(14, 6))
width = 0.8 / len(VARIANTS)
for i, (name, _, _, color) in enumerate(VARIANTS):
    xs = [k + (i - len(VARIANTS) / 2 + 0.5) * width for k in range(len(UDFS))]
    ax.bar(xs, [values[(name, u)] for u in UDFS], width=width, color=color, label=name, edgecolor="white", linewidth=0.5)
ax.set_xticks(range(len(UDFS)))
ax.set_xticklabels(UDFS)
ax.set_ylabel("cost per row (µs; best of 2 rounds, x10 minus tiny data)")
ax.set_title("Four UDFBench UDFs per row and vectorized (pandas): NES and PyFlink, one worker thread / parallelism 1, CPUs 8-15")
ax.legend(fontsize=8, frameon=False, ncol=2, loc="upper left")
ax.grid(axis="y", color="#dddddd")
ax.set_axisbelow(True)
ax.spines[["top", "right"]].set_visible(False)
fig.tight_layout()
fig.savefig(os.path.join(HERE, "pandas_cost_per_row.png"), dpi=110)
