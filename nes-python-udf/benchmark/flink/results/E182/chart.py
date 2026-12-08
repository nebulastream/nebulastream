# /// script
# dependencies = ["matplotlib"]
# ///
"""E182 chart: where the time per row of pre + model + post goes, per case and variant.
- Flink: pre, model and post timed inside the UDF in the e2e run (stage_ms_per_row); rest = e2e - their sum (Flink, data
  movement), shown when positive.
- NES: pre and post from their own queries, model = e2e - pre - post (MODEL_INFERENCE; NES has no timer inside the query).
Usage: uv run chart.py"""
import json
import os

import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
CASES = ["tabular_titanic", "text_sst2", "text_minilm", "vision_mobilenet"]
VARIANTS = ["NES INLINE (Codon)", "NES IN_PROCESS (CPython)", "Flink thread", "Flink process"]

parts = {}
nes = {}
for line in open(os.path.join(HERE, "../../../results/E182-ml-e2e.jsonl")):
    record = json.loads(line)
    if record["level"] == "port" and "seconds_per_row" in record:
        name = "NES INLINE (Codon)" if record["execution"] == "INLINE" else "NES IN_PROCESS (CPython)"
        nes[(name, record["case"], record["shape"])] = record["seconds_per_row"] * 1e3
for case in CASES:
    for name in VARIANTS[:2]:
        pre, post, e2e = nes[(name, case, "pre")], nes[(name, case, "post")], nes[(name, case, "e2e")]
        parts[(name, case)] = {"pre": pre, "model": e2e - pre - post, "post": post, "rest": 0.0, "e2e": e2e}
for line in open(os.path.join(HERE, "flink.jsonl")):
    record = json.loads(line)
    stages = record["stage_ms_per_row"]
    rest = record["ms_per_row"] - sum(stages.values())
    parts[(f"Flink {record['mode']}", record["case"])] = {**stages, "rest": rest, "e2e": record["ms_per_row"]}

SEGMENTS = [("pre", "pre UDF", "#7fb2f0"), ("model", "model (OpenVINO, one thread)", "#e8a33d"), ("post", "post UDF", "#5cbf7d"),
            ("rest", "rest (Flink: e2e - pre - model - post)", "#bbbbbb")]
fig, axes = plt.subplots(1, 4, figsize=(17, 5.8))
for ax, case in zip(axes, CASES):
    bottoms = [0.0] * len(VARIANTS)
    for key, label, color in SEGMENTS:
        heights = [max(0.0, parts[(v, case)][key]) for v in VARIANTS]
        ax.bar(range(len(VARIANTS)), heights, bottom=bottoms, color=color, label=label, edgecolor="white", linewidth=0.5)
        bottoms = [b + h for b, h in zip(bottoms, heights)]
    top = max(bottoms)
    for i, v in enumerate(VARIANTS):
        p = parts[(v, case)]
        ax.text(i, bottoms[i] + top * 0.01, f"{p['e2e']:.3g} ms\nmodel {p['model'] / p['e2e'] * 100:.0f} %", ha="center", va="bottom",
                fontsize=8)
    ax.set_title(case)
    ax.set_xticks(range(len(VARIANTS)))
    ax.set_xticklabels([v.replace(" (", "\n(").replace("Flink ", "Flink\n") for v in VARIANTS], fontsize=8)
    ax.set_ylim(0, top * 1.2)
    ax.grid(axis="y", color="#dddddd")
    ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
axes[0].set_ylabel("time per row (ms)")
handles, labels = axes[0].get_legend_handles_labels()
fig.legend(handles, labels, loc="lower center", ncol=4, frameon=False, fontsize=9)
fig.suptitle("Where the time of pre + model + post goes, per row. NES: model = end to end - pre - post (MODEL_INFERENCE); "
             "Flink: timed inside the UDF. One worker thread / parallelism 1, CPUs 8-15", fontsize=10)
fig.tight_layout(rect=(0, 0.06, 1, 1))
fig.savefig(os.path.join(HERE, "ml_breakdown.png"), dpi=110)
for case in CASES:
    for v in VARIANTS:
        p = parts[(v, case)]
        print(f"{case:17} {v:25} e2e {p['e2e']:8.4f} pre {p['pre']:8.4f} model {p['model']:8.4f} ({p['model'] / p['e2e'] * 100:3.0f} %) "
              f"post {p['post']:7.4f} rest {p['rest']:8.4f}")
