# /// script
# dependencies = ["matplotlib"]
# ///
# E175 chart: the phases of each compile in one process (left), and the LLVM functions of each compile (right). Usage: uv run chart.py
import json, os, re, statistics as st
import matplotlib.pyplot as plt
here = os.path.dirname(os.path.abspath(__file__))
R = [r for r in (json.loads(l) for l in open(os.path.join(here, "order.jsonl"))) if not r["warmup"]]
names = {"empty": "small UDF", "title": "title-case UDF", "re_udf": "UDF with re", "numpy_small": "numpy UDF", "numpy_small2": "numpy UDF B"}
pos = sorted({r["position"] for r in R}); seen = set(); labels = []
for p in pos:
    c = next(r["case"] for r in R if r["position"] == p)
    labels.append(f"{p}. {names[c]}" + (" again" if c in seen else "") + (" (first numpy)" if c == "numpy_small" else "") + (" (second numpy)" if c == "numpy_small2" else ""))
    seen.add(c)
def sizes(r):
    head, ms = r["sizes"].split("; ms:")
    d = dict((k.strip(), float(v)) for k, v in (x.rsplit(" ", 1) for x in ms.split(",")))
    fi = re.findall(r"(cell|linked|kept|after O1) (\d+)/(\d+)", head)
    d.update({f"{k} f": int(a) for k, a, _ in fi}); d.update({f"{k} i": int(b) for k, _, b in fi})
    d["base bytes"] = int(re.search(r"base bitcode (\d+)", head).group(1))
    return d
segments = [("LLVM IR emission", "#4daf7c", lambda r, s: r["phases_ms"]["LLVM IR"]),
            ("read + link base module", "#1b7f4f", lambda r, s: s["base link"]),
            ("rest of link step", "#a6dcbf", lambda r, s: r["phases_ms"]["link"] - s["base link"]),
            ("remove unused functions", "#f2b880", lambda r, s: s["keep only used"]),
            ("LLVM O1", "#e07b39", lambda r, s: s["O1"])]
fig, (a, b) = plt.subplots(1, 2, figsize=(14, 6.2), sharey=True)
y = list(range(len(pos)))[::-1]
left = [0.0] * len(pos)
for name, color, fn in segments:
    vals = [st.mean(fn(r, sizes(r)) for r in R if r["position"] == p) / 1000 for p in pos]
    a.barh(y, vals, left=left, color=color, label=name, edgecolor="white", linewidth=1.5)
    left = [l + v for l, v in zip(left, vals)]
for yy, l, p in zip(y, left, pos):
    kb = sizes(next(r for r in R if r["position"] == p))["base bytes"] / 1e6
    a.text(l + 0.01, yy, f"{l:.2f} s  (base module {kb:.2f} MB)", va="center", fontsize=8.5)
a.set_yticks(y); a.set_yticklabels(labels, fontsize=9); a.set_xlim(0, 1.3); a.set_xlabel("seconds, mean of 5 runs")
a.set_title("LLVM part of each compile (without parse, Codon IR passes, base import)", fontsize=10); a.legend(fontsize=8, frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.13), ncol=3)
first = [sizes(next(r for r in R if r["position"] == p)) for p in pos]
own = [s["cell f"] for s in first]; frombase = [s["linked f"] - s["cell f"] for s in first]; kept = [s["kept f"] for s in first]
b.barh([v + 0.2 for v in y], own, height=0.38, color="#2c6fdb", label="functions emitted for the UDF's cell")
b.barh([v + 0.2 for v in y], frombase, left=own, height=0.38, color="#9ec2f7", label="functions linked from the base module")
b.barh([v - 0.2 for v in y], kept, height=0.38, color="#e07b39", label="functions left after removing the unused ones")
for yy, o, f, k in zip(y, own, frombase, kept):
    b.text(o + f + 20, yy + 0.2, f"{o + f}", va="center", fontsize=8); b.text(k + 20, yy - 0.2, f"{k}", va="center", fontsize=8)
b.set_xlabel("LLVM functions with a body"); b.set_title("Size of the LLVM module", fontsize=10); b.legend(fontsize=8, frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.13), ncol=2)
for ax in (a, b): ax.spines[["top", "right"]].set_visible(False)
fig.suptitle("Why later UDFs spend more time in the LLVM steps: the base module grows when numpy is added to it")
fig.tight_layout(); fig.savefig(os.path.join(here, "llvm_steps.png"), dpi=110)
