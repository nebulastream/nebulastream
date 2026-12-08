# /// script
# dependencies = ["matplotlib"]
# ///
"""E181 chart: time per row of four ML cases (port level) in NES and PyFlink: pre, post, and pre + model + post. NES:
../../../results/E181-ml-e2e.jsonl; Flink: flink.jsonl, with repeat.jsonl averaged in where it has values (mobilenet pre,
sst2 e2e). Log scale. Usage: uv run chart.py"""
import json
import os
import statistics

import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
CASES = ["tabular_titanic", "text_sst2", "text_minilm", "vision_mobilenet"]
SHAPES = [("pre", "pre UDF"), ("post", "post UDF"), ("e2e", "pre + model + post")]
VARIANTS = [("NES INLINE (Codon)", "#1f3f80"), ("NES IN_PROCESS (CPython)", "#4a8fe0"), ("Flink thread", "#f2b880"),
            ("Flink process", "#c0392b")]

values = {}
for line in open(os.path.join(HERE, "../../../results/E181-ml-e2e.jsonl")):
    record = json.loads(line)
    if record["level"] == "port" and "seconds_per_row" in record:
        name = "NES INLINE (Codon)" if record["execution"] == "INLINE" else "NES IN_PROCESS (CPython)"
        values[(name, record["case"], record["shape"])] = [record["seconds_per_row"] * 1e3]
repeats = {}
for line in open(os.path.join(HERE, "repeat.jsonl")):
    record = json.loads(line)
    repeats.setdefault((f"Flink {record['mode']}", record["case"], record["shape"]), []).append(record["ms_per_row"])
for line in open(os.path.join(HERE, "flink.jsonl")):
    record = json.loads(line)
    key = (f"Flink {record['mode']}", record["case"], record["shape"])
    values[key] = [record["ms_per_row"]] + repeats.get(key, [])

fig, axes = plt.subplots(1, 3, figsize=(16, 5.5))
width = 0.8 / len(VARIANTS)
for ax, (shape, title) in zip(axes, SHAPES):
    for i, (name, color) in enumerate(VARIANTS):
        xs = [k + (i - len(VARIANTS) / 2 + 0.5) * width for k in range(len(CASES))]
        ax.bar(xs, [statistics.mean(values[(name, c, shape)]) for c in CASES], width=width, color=color, label=name,
               edgecolor="white", linewidth=0.5)
    ax.set_yscale("log")
    ax.set_title(title)
    ax.set_xticks(range(len(CASES)))
    ax.set_xticklabels([c.replace("_", "\n", 1) for c in CASES])
    ax.grid(axis="y", color="#dddddd", which="both")
    ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
axes[0].set_ylabel("time per row (ms, log scale)")
axes[0].legend(fontsize=9, frameon=False, loc="upper left")
fig.suptitle("ML pre- and post-processing UDFs (port level) in NES and PyFlink; the model runs in OpenVINO on one thread in both; "
             "one worker thread / parallelism 1, CPUs 8-15")
fig.tight_layout()
fig.savefig(os.path.join(HERE, "ml_time_per_row.png"), dpi=110)
for shape, _ in SHAPES:
    for case in CASES:
        print(shape, case, " ".join(f"{name}: {statistics.mean(values[(name, case, shape)]):.4f}" for name, _ in VARIANTS))
