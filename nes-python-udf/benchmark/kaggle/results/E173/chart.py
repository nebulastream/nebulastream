# /// script
# dependencies = ["matplotlib"]
# ///
# E173 chart: compile cache in the runner (left) and in the systests (right). Usage: uv run chart.py
import json, os, statistics
import matplotlib.pyplot as plt
here = os.path.dirname(os.path.abspath(__file__))
R = [json.loads(l) for l in open(os.path.join(here, "runner.jsonl"))]
S = [json.loads(l) for l in open(os.path.join(here, "systest.jsonl"))]
cases = [("empty", "Empty UDF"), ("numpy_small", "numpy UDF"), ("whole_port", "Whole port"), ("assign_window", "assign_window")]
fig, (a, b) = plt.subplots(1, 2, figsize=(13, 5.2))
labels, comp, jit, rest = [], [], [], []
for c, name in cases:
    for kind, k in (("miss", "empty cache"), ("hit", "cache hit")):
        rs = [r for r in R if r["case"] == c and r["kind"] == kind]
        cm = statistics.mean(r["runner"]["compile_ms"] for r in rs) / 1000; jm = statistics.mean(r["runner"]["jit_ms"] for r in rs) / 1000
        w = statistics.mean(r["wall_s"] for r in rs)
        labels.append(f"{name}, {k}"); comp.append(cm); jit.append(jm); rest.append(max(w - cm - jm, 0))
y = range(len(labels))[::-1]
a.barh(y, comp, color="#e07b39", label="Codon compile / cache load", edgecolor="white", linewidth=2)
a.barh(y, jit, left=comp, color="#999999", label="JIT (not cached)", edgecolor="white", linewidth=2)
a.barh(y, rest, left=[c + j for c, j in zip(comp, jit)], color="#cccccc", label="rest of the process", edgecolor="white", linewidth=2)
for yy, c, j, r in zip(y, comp, jit, rest): a.text(c + j + r + 0.8, yy, f"{c + j + r:.1f} s", va="center", fontsize=9)
a.set_yticks(list(y)); a.set_yticklabels(labels, fontsize=9); a.set_xlabel("seconds per runner process (mean of 3 or 6 runs)")
a.set_title("Runner, one UDF per process"); a.legend(loc="lower right", fontsize=8, frameon=False); a.set_xlim(0, 78)
groups = [("UDF tests, interpreter", "r\\d_interpreter_empty", "r\\d_interpreter_hit"), ("UDF tests, compiler", "r\\d_compiler_empty", "r\\d_compiler_hit")]
import re
def m(p): return statistics.mean(s["wall_s"] for s in S if re.fullmatch(p, s["name"]))
bars = [("UDF tests (389), interpreter,\nempty cache", m(r"r\d_interpreter_empty"), "#e07b39"),
        ("UDF tests (389), interpreter,\ncache hit", m(r"r\d_interpreter_hit"), "#2c6fdb"),
        ("UDF tests (389), compiler,\nempty cache", m(r"r\d_compiler_empty"), "#e07b39"),
        ("UDF tests (389), compiler,\ncache hit", m(r"r\d_compiler_hit2?"), "#2c6fdb"),
        ("Function tests (222, no UDF),\ninterpreter", statistics.mean(s["wall_s"] for s in S if s["name"] in ("function_r2", "function_r3", "function_r4") and s["mode"] == "INTERPRETER"), "#999999"),
        ("Function tests (222, no UDF),\ncompiler", statistics.mean(s["wall_s"] for s in S if s["name"].startswith("function") and s["mode"] == "COMPILER"), "#999999")]
y = range(len(bars))[::-1]
b.barh(list(y), [v for _, v, _ in bars], color=[c for *_, c in bars], edgecolor="white", linewidth=2)
for yy, (_, v, _) in zip(y, bars): b.text(v + 2, yy, f"{v:.0f} s", va="center", fontsize=9)
b.set_yticks(list(y)); b.set_yticklabels([l for l, *_ in bars], fontsize=9); b.set_xlabel("wall time of the systest run (s)"); b.set_xlim(0, 215)
b.set_title("Systests (orange: empty cache, blue: cache hit)\ncompiler mode adds ~0.12 s per query, also without UDFs", fontsize=10)
for ax in (a, b): ax.spines[["top", "right"]].set_visible(False)
fig.suptitle("Codon compile cache, repeated"); fig.tight_layout(); fig.savefig(os.path.join(here, "cache.png"), dpi=110)
