# /// script
# dependencies = ["matplotlib"]
# ///
"""How the time per row of chart udfbench_vs_cpython.png is measured, per approach: what runs in the process, and what
the timer covers. Widths are not to scale. Usage: uv run measurement_diagram.py"""
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

HERE = os.path.dirname(os.path.abspath(__file__))
INK, MUTED, OFF, FIRST, TIMED = "#0b0b0b", "#52514e", "#e6e5df", "#f3d9a6", "#6fb07f"

LANES = [
    ("CPython, PyPy", "interpreters.py,\none process per UDF",
     [("interpreter start,\nimport UDF", OFF), ("read CSV into\nPython tuples", OFF), ("pass 1", FIRST),
      ("passes 2 ... N\n(3-20 passes, ≤10 s)", TIMED)]),
    ("Codon (Patched),\nNumba", "nes-python-udf-runner\n(C++), one process per UDF",
     [("process start", OFF), ("read CSV into\nmemory (bytes)", OFF), ("compile + JIT", OFF), ("round 0", FIRST),
      ("rounds 1-3", TIMED)]),
    ("Babelfish", "UdfBenchRunner (Java),\none JVM per UDF",
     [("JVM start", OFF), ("read CSV", OFF), ("query setup", OFF), ("warm-up rounds\n(≤30, ≤20 s)", FIRST),
      ("rounds 1-3", TIMED)]),
    ("LPython", "C driver of the\ncompiled UDF",
     [("compile\n(separate step)", OFF), ("read args.tsv", OFF), ("round 0", FIRST), ("rounds 1-3", TIMED)]),
]

fig = plt.figure(figsize=(11, 8.2), dpi=170)
ax = fig.add_axes([0.0, 0.40, 1.0, 0.52])
ax.set_xlim(0, 100)
ax.set_ylim(len(LANES) - 0.4, -0.9)
ax.axis("off")
x0, x1 = 24, 99
for i, (name, how, segments) in enumerate(LANES):
    ax.text(0.5, i - 0.08, name, fontsize=10, fontweight="bold", va="center", color=INK)
    ax.text(0.5, i + 0.22, how, fontsize=7, va="center", color=MUTED)
    width = (x1 - x0) / len(segments)
    for k, (label, color) in enumerate(segments):
        left = x0 + k * width
        ax.add_patch(FancyBboxPatch((left + 0.4, i - 0.3), width - 0.8, 0.6, boxstyle="square,pad=0",
                                    facecolor=color, edgecolor="white", lw=1))
        ax.text(left + width / 2, i, label, fontsize=7.5, ha="center", va="center", color=INK)
    left = x0 + (len(segments) - 1) * width
    ax.annotate("", xy=(left + 0.6, i + 0.4), xytext=(x1 - 0.6, i + 0.4),
                arrowprops=dict(arrowstyle="|-|", color=INK, lw=0.8, mutation_scale=3))
    ax.text(left + width / 2, i + 0.47, "best of these = time per row", fontsize=6.5, ha="center", va="top", color=INK)
for color, label, x in ((OFF, "not timed for the chart", x0), (FIRST, "timed, reported apart (first / warm-up)", x0 + 18),
                        (TIMED, "timed: the best pass ÷ rows is the dot in the chart", x0 + 45)):
    ax.add_patch(FancyBboxPatch((x, -0.78), 2.2, 0.22, boxstyle="square,pad=0", facecolor=color,
                                edgecolor="none"))
    ax.text(x + 3, -0.67, label, fontsize=7.5, va="center", color=INK)

# one row inside a timed pass
bx = fig.add_axes([0.0, 0.02, 1.0, 0.33])
bx.set_xlim(0, 100)
bx.set_ylim(2.3, -0.75)
bx.axis("off")
bx.text(0.5, -0.5, "One row inside a timed pass", fontsize=10, fontweight="bold", color=INK)
ROWS = [
    ("CPython, PyPy", [("for row in rows:", OFF), ("function(None, *row)\nargs are Python str/int/float", TIMED),
                       ("UDF body", TIMED), ("result dropped", TIMED)]),
    ("Codon (Patched),\nNumba (runner)", [("C++ loop: pointer + size\nof each field", TIMED),
                                          ("UDF entry: bytes →\nUDF types", TIMED), ("UDF body", TIMED),
                                          ("result → bytes,\nchecksum", TIMED)]),
]
for i, (name, steps) in enumerate(ROWS):
    bx.text(0.5, i, name, fontsize=9, va="center", color=INK, fontweight="bold")
    width = (x1 - x0) / len(steps)
    for k, (label, color) in enumerate(steps):
        left = x0 + k * width
        bx.add_patch(FancyBboxPatch((left + 0.4, i - 0.32), width - 0.8, 0.64, boxstyle="square,pad=0",
                                    facecolor=color if k or i else TIMED, edgecolor="white", lw=1, alpha=0.9))
        bx.text(left + width / 2, i, label, fontsize=7.5, ha="center", va="center", color=INK)
bx.text(x0, 1.75, "CPython and PyPy get their arguments as ready Python objects and keep no result. The runner's time includes "
        "the conversion\nat the UDF boundary, as in NES. So the CPython and PyPy times are, if anything, a little too low; "
        "in NES, IN_PROCESS adds\nthe conversion of each field to a Python object and back.", fontsize=7.5, color=MUTED, va="top")

fig.suptitle("How the time per row is measured: no start-up, no compile, no data loading; steady-state calls only",
             x=0.01, y=0.985, ha="left", fontsize=12, fontweight="bold")
fig.savefig(os.path.join(HERE, "measurement_diagram.png"), facecolor="white")
