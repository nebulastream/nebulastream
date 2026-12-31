# /// script
# dependencies = ["matplotlib"]
# ///
"""Draws the real-UDF coverage per experiment and the causes of the remaining rejects."""
import json, sys
from pathlib import Path
import matplotlib.pyplot as plt

R = Path(__file__).resolve().parent.parent
RUNS = [("E150", "E150-real-udfs-codon.jsonl"), ("E207", "E207/regression-static-real-udfs-codon.jsonl"),
        ("E208", "E208/regression-missing-real-udfs-codon.jsonl"), ("E209", "E209/regression-nonedef-real-udfs-codon.jsonl"),
        ("E210", "E210/regression-retype-real-udfs-codon.jsonl"), ("E211", "E211/psi-union-real-udfs-codon.jsonl"),
        ("E212", "E212/psi-loops-real-udfs-codon.jsonl"), ("E213", "E213/psi-narrow-real-udfs-codon.jsonl"),
        ("E214", "E214/psi-records-real-udfs-codon.jsonl")]
CAUSES = [("Missing stdlib module\n(urllib.parse 9, struct 2, other 3)", 14),
          ("Type-system limits\n(Optional/None, unions, JSON Value)", 12),
          ("Third-party library\n(pandas, scipy, pyspark, ...)", 7),
          ("Missing time/datetime function\n(strptime, strftime, timezone)", 6),
          ("print() in UDF", 2), ("eval()", 1), ("Unhoisted lazy import", 1)]

def counts(f):
    s = [json.loads(l)["status"] for l in open(R / f)]
    return {k: s.count(k) for k in ("ok", "reject", "diff", "reference-error")}

c = [counts(f) for _, f in RUNS]
blue, ink, ink2 = "#257de0", "#191919", "#666666"
plt.rcParams.update({"font.size": 10, "axes.edgecolor": "#cccccc", "axes.labelcolor": ink2,
                     "xtick.color": ink2, "ytick.color": ink2})
fig, (a, b) = plt.subplots(1, 2, figsize=(13, 4.8), gridspec_kw={"width_ratios": [1, 1.15]})
x = range(len(RUNS))
a.plot(x, [v["ok"] for v in c], color=blue, lw=2, marker="o", ms=7)
for i, v in enumerate(c):
    if i in (0, len(c) - 1) or c[i]["ok"] != c[i - 1]["ok"]:
        a.annotate(str(v["ok"]), (i, v["ok"]), textcoords="offset points", xytext=(0, 8), ha="center", color=ink)
a.set_xticks(list(x), [n for n, _ in RUNS])
a.set_ylim(165, 180); a.set_ylabel("UDFs with the same output as CPython")
a.set_title("Real UDFs: 174 of 220 runnable correct (was 170)", loc="left", color=ink)
a.grid(axis="y", color="#eeeeee"); a.spines[["top", "right"]].set_visible(False)
a.text(0, 165.6, "258 UDFs; 38 fail in CPython itself, 3 differ", color=ink2, fontsize=9)
labels, vals = zip(*CAUSES[::-1])
bars = b.barh(labels, vals, color=blue, height=0.6)
for r, v in zip(bars, vals):
    b.text(v + 0.2, r.get_y() + r.get_height() / 2, str(v), va="center", color=ink)
b.set_title("Causes of the 43 rejected UDFs", loc="left", color=ink)
b.spines[["top", "right"]].set_visible(False); b.set_xticks([])
b.spines["bottom"].set_visible(False)
fig.tight_layout()
fig.savefig(sys.argv[1], dpi=150)
