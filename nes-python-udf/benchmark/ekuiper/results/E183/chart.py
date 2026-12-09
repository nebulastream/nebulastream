# /// script
# dependencies = ["matplotlib"]
# ///
"""E183 chart: titanic end to end (pre + model + post) per row in NES, PyFlink and eKuiper, split into pre, model, post and
rest. NES and Flink from E182; eKuiper: pre and post from their own rules, model = onnx() rule - plain rule,
rest = e2e - pre - model - post (the plain rule's cost is in pre and post, as each runs a rule).
Usage: uv run chart.py"""
import json
import os

import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
BENCH = os.path.join(HERE, "..", "..", "..")

bars = {}
for line in open(os.path.join(BENCH, "results", "E182-ml-e2e.jsonl")):
    r = json.loads(line)
    if r["level"] == "port" and r["case"] == "tabular_titanic" and "seconds_per_row" in r:
        name = "NES INLINE\n(Codon)" if r["execution"] == "INLINE" else "NES IN_PROCESS\n(CPython)"
        bars.setdefault(name, {})[r["shape"]] = r["seconds_per_row"] * 1e3
for name, p in bars.items():
    bars[name] = {"pre": p["pre"], "model": p["e2e"] - p["pre"] - p["post"], "post": p["post"], "rest": 0.0, "e2e": p["e2e"]}
for line in open(os.path.join(BENCH, "flink", "results", "E182", "flink.jsonl")):
    r = json.loads(line)
    if r["case"] == "tabular_titanic":
        s = r["stage_ms_per_row"]
        bars[f"Flink {r['mode']}"] = {**s, "rest": r["ms_per_row"] - sum(s.values()), "e2e": r["ms_per_row"]}
e = {json.loads(l)["shape"]: json.loads(l)["ms_per_row"] for l in open(os.path.join(HERE, "ekuiper.jsonl"))}
model = e["model"] - e["sql"]
bars["eKuiper\n(Python plugin)"] = {"pre": e["pre"], "model": model, "post": e["post"], "rest": e["e2e"] - e["pre"] - model - e["post"],
                                    "e2e": e["e2e"]}

order = ["NES INLINE\n(Codon)", "NES IN_PROCESS\n(CPython)", "Flink thread", "Flink process", "eKuiper\n(Python plugin)"]
segments = [("pre", "pre UDF", "#7fb2f0"), ("model", "model", "#e8a33d"), ("post", "post UDF", "#5cbf7d"),
            ("rest", "rest (system, data movement)", "#bbbbbb")]
fig, ax = plt.subplots(figsize=(9, 5.2))
bottoms = [0.0] * len(order)
for key, label, color in segments:
    heights = [max(0.0, bars[n][key]) for n in order]
    ax.bar(range(len(order)), heights, bottom=bottoms, color=color, label=label, edgecolor="white", linewidth=0.5)
    bottoms = [b + h for b, h in zip(bottoms, heights)]
for i, n in enumerate(order):
    ax.text(i, bottoms[i] * 1.01 + 0.01, f"{bars[n]['e2e']:.3g} ms", ha="center", va="bottom", fontsize=9)
ax.set_xticks(range(len(order)))
ax.set_xticklabels([n.replace("Flink ", "Flink\n") for n in order], fontsize=9)
ax.set_ylabel("time per row (ms)")
ax.set_ylim(0, max(bottoms) * 1.15)
ax.grid(axis="y", color="#dddddd")
ax.set_axisbelow(True)
ax.spines[["top", "right"]].set_visible(False)
ax.legend(frameon=False, fontsize=9, loc="upper left")
ax.set_title("Titanic (logistic regression), pre + model + post per row. Model: NES and Flink OpenVINO, eKuiper onnxruntime;\n"
             "one thread, CPUs 8-15", fontsize=10)
fig.tight_layout()
fig.savefig(os.path.join(HERE, "titanic_systems.png"), dpi=110)
for n in order:
    b = bars[n]
    print(f"{n.replace(chr(10), ' '):28} e2e {b['e2e']:.4f} pre {b['pre']:.4f} model {b['model']:.4f} post {b['post']:.4f} rest {b['rest']:.4f}")
