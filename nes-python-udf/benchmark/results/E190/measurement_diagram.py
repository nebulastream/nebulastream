# /// script
# dependencies = ["matplotlib"]
# ///
"""How the time per row of chart udfbench_vs_cpython.png is measured, per approach: what runs in the process, and what
the timer covers. Widths are not to scale. HiPy as in E190 (no LingoDB query). Usage: uv run measurement_diagram.py"""
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

HERE = os.path.dirname(os.path.abspath(__file__))
INK, MUTED, OFF, FIRST, TIMED = "#0b0b0b", "#52514e", "#e6e5df", "#f3d9a6", "#6fb07f"

LANES = [
    ("CPython, PyPy", "interpreters.py", [("start", OFF), ("load rows", OFF), ("pass 1", FIRST), ("passes 2-N", TIMED)]),
    ("Codon (Patched), Numba", "C++ runner", [("start", OFF), ("load rows", OFF), ("compile", OFF), ("round 0", FIRST),
                                            ("rounds 1-3", TIMED)]),
    ("Babelfish", "Java runner", [("JVM start", OFF), ("load rows", OFF), ("setup", OFF), ("warm-up", FIRST),
                                  ("rounds 1-3", TIMED)]),
    ("LPython", "C driver", [("compile", OFF), ("load rows", OFF), ("round 0", FIRST), ("rounds 1-3", TIMED)]),
    ("HiPy", "C++ driver, LingoDB lowering", [("compile", OFF), ("load rows", OFF), ("round 0", FIRST),
                                              ("rounds 1-3+", TIMED)]),
]

fig = plt.figure(figsize=(10, 7.6), dpi=170)
ax = fig.add_axes([0.0, 0.42, 1.0, 0.50])
ax.set_xlim(0, 100)
ax.set_ylim(len(LANES) - 0.4, -0.9)
ax.axis("off")
x0, x1 = 22, 99
for i, (name, how, segments) in enumerate(LANES):
    ax.text(0.5, i - 0.1, name, fontsize=9.5, fontweight="bold", va="center", color=INK)
    ax.text(0.5, i + 0.2, how, fontsize=7.5, va="center", color=MUTED)
    width = (x1 - x0) / len(segments)
    for k, (label, color) in enumerate(segments):
        left = x0 + k * width
        ax.add_patch(FancyBboxPatch((left + 0.4, i - 0.32), width - 0.8, 0.64, boxstyle="square,pad=0",
                                    facecolor=color, edgecolor="white", lw=1))
        ax.text(left + width / 2, i, label, fontsize=8, ha="center", va="center", color=INK)
for color, label, x in ((OFF, "not timed", x0), (FIRST, "first run, not used", x0 + 18), (TIMED, "best run ÷ rows = time per row", x0 + 42)):
    ax.add_patch(FancyBboxPatch((x, -0.78), 2.2, 0.22, boxstyle="square,pad=0", facecolor=color, edgecolor="none"))
    ax.text(x + 3, -0.67, label, fontsize=8, va="center", color=INK)

# one row inside a timed run
bx = fig.add_axes([0.0, 0.03, 1.0, 0.36])
bx.set_xlim(0, 100)
bx.set_ylim(3.9, -0.85)
bx.axis("off")
bx.text(0.5, -0.55, "One row inside a timed run", fontsize=10, fontweight="bold", color=INK)
ROWS = [
    ("CPython, PyPy", [("Python loop", TIMED), ("args: Python objects", TIMED), ("UDF", TIMED), ("result dropped", TIMED)]),
    ("Codon (Patched), Numba", [("C++ loop", TIMED), ("bytes → UDF types", TIMED), ("UDF", TIMED), ("result → bytes", TIMED)]),
    ("LPython", [("C loop", TIMED), ("args: C strings, doubles", TIMED), ("UDF", TIMED), ("result dropped", TIMED)]),
    ("HiPy", [("C++ loop", TIMED), ("bytes → VarLen32", TIMED), ("UDF", TIMED), ("result → bytes", TIMED)]),
]
for i, (name, steps) in enumerate(ROWS):
    bx.text(0.5, i, name, fontsize=9, va="center", color=INK, fontweight="bold")
    width = (x1 - x0) / len(steps)
    for k, (label, color) in enumerate(steps):
        left = x0 + k * width
        bx.add_patch(FancyBboxPatch((left + 0.4, i - 0.34), width - 0.8, 0.68, boxstyle="square,pad=0",
                                    facecolor=color, edgecolor="white", lw=1, alpha=0.9))
        bx.text(left + width / 2, i, label, fontsize=8, ha="center", va="center", color=INK)
bx.text(x0, 3.65, "CPython, PyPy and LPython skip the conversion that NES needs, so their times are a little low.",
        fontsize=8, color=MUTED, va="center")

fig.suptitle("How the time per row is measured: steady state only, no start-up or compile",
             x=0.01, y=0.985, ha="left", fontsize=12, fontweight="bold")
fig.savefig(os.path.join(HERE, "measurement_diagram.png"), facecolor="white")
