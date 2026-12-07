# /// script
# dependencies = ["matplotlib"]
# ///
# E176 chart: UDF bitcode size (left) and UDF systest wall time (right) before and after pruning the debug information. Usage: uv run chart.py
import json, os, re, statistics as st
import matplotlib.pyplot as plt
here = os.path.dirname(os.path.abspath(__file__)); results = os.path.dirname(here)
sz = json.load(open(os.path.join(here, "bitcode_sizes.json")))
def walls(path):
    S = [json.loads(l) for l in open(path)]
    m = lambda p: st.mean(s["wall_s"] for s in S if re.fullmatch(p, s["name"]))
    return [m(r"r\d_interpreter_empty"), m(r"r\d_interpreter_hit"), m(r"r\d_compiler_empty"), m(r"r\d_compiler_hit2?")]
before, after = walls(os.path.join(results, "E173/systest.jsonl")), walls(os.path.join(here, "systest.jsonl"))
fig, (a, b) = plt.subplots(1, 2, figsize=(13, 4.8))
y = list(range(len(sz["udfs"])))[::-1]
a.barh([v + 0.2 for v in y], [x / 1000 for x in sz["before_bytes"]], height=0.38, color="#999999", label="before")
a.barh([v - 0.2 for v in y], [x / 1000 for x in sz["after_bytes"]], height=0.38, color="#2c6fdb", label="after")
for yy, x0, x1 in zip(y, sz["before_bytes"], sz["after_bytes"]):
    a.text(x0 / 1000 + 6, yy + 0.2, f"{x0 / 1000:.0f} KB", va="center", fontsize=8.5); a.text(x1 / 1000 + 6, yy - 0.2, f"{x1 / 1000:.0f} KB (-{100 - 100 * x1 / x0:.0f} %)", va="center", fontsize=8.5)
a.set_yticks(y); a.set_yticklabels(sz["udfs"]); a.set_xlim(0, 700); a.set_xlabel("pipeline bitcode of the UDF (KB)")
a.set_title("UDF bitcode (compiled in this order in one worker)", fontsize=10); a.legend(frameon=False, fontsize=9, loc="lower right")
labels = ["interpreter,\nempty cache", "interpreter,\ncache hit", "compiler,\nempty cache", "compiler,\ncache hit"]
y = list(range(4))[::-1]
b.barh([v + 0.2 for v in y], before, height=0.38, color="#999999", label="before")
b.barh([v - 0.2 for v in y], after, height=0.38, color="#2c6fdb", label="after")
for yy, x0, x1 in zip(y, before, after):
    b.text(x0 + 2, yy + 0.2, f"{x0:.0f} s", va="center", fontsize=8.5); b.text(x1 + 2, yy - 0.2, f"{x1:.0f} s (-{100 - 100 * x1 / x0:.0f} %)", va="center", fontsize=8.5)
b.set_yticks(y); b.set_yticklabels(labels); b.set_xlim(0, 230); b.set_xlabel("wall time (s), mean of 2-4 runs")
b.set_title("UDF systests (389 queries); compile cache 93 MB -> 34 MB", fontsize=10); b.legend(frameon=False, fontsize=9, loc="lower right")
for ax in (a, b): ax.spines[["top", "right"]].set_visible(False)
fig.suptitle("Debug information of removed globals removed from Codon UDF modules"); fig.tight_layout(); fig.savefig(os.path.join(here, "strip.png"), dpi=110)
