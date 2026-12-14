# /// script
# requires-python = ">=3.11"
# dependencies = ["matplotlib", "numpy"]
# ///
"""Speed-up of each compiler over CPython for the UDFBench scalar UDFs, without the query engine (chart 17b).

Sources: Codon (Patched) E79-runner, Numba E78-runner, LPython E80-lpython, Babelfish E81-babelfish (best round;
Babelfish per input row, as it drops rows with a null field before the UDF).
CPython 3.14 and PyPy 7.3.20: E187 (plain calls over the rows without a NULL argument, best pass);
rescaled to all rows of the runner (NULL rows cost nothing), as the runner counts all rows.
Run: uv run udfbench_vs_cpython.py
"""
import json
import math
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

RES = "/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/nes-python-udf/benchmark/results"
OUT = os.path.dirname(os.path.abspath(__file__))
INK, MUTED, GRID = "#0b0b0b", "#52514e", "#e1e0d9"
ORDER = ["Codon (Patched)", "Numba", "Babelfish", "LPython"]
COL = {"Codon (Patched)": "#2a78d6", "Numba": "#eb6834", "Babelfish": "#1baf7a", "LPython": "#898781"}


def rows(f):
    return [json.loads(l) for l in open(os.path.join(RES, f))]


ns = {c: {} for c in ORDER}
for r in rows("E79-runner.jsonl"):
    if r.get("return_code") == 0:
        ns["Codon (Patched)"][r["udf"]] = r["best_ns_per_row"]
for r in rows("E78-runner.jsonl"):
    if r["compiler"] == "Numba" and r.get("return_code") == 0 and r.get("best_ns_per_row"):
        ns["Numba"][r["udf"]] = r["best_ns_per_row"]
for r in rows("E80-lpython.jsonl"):
    if r.get("supported") and r.get("return_code") == 0:
        ns["LPython"][r["udf"]] = r["best_ns_per_row"]
for r in rows("E81-babelfish.jsonl"):
    if r.get("return_code") == 0:
        ns["Babelfish"][r["udf"]] = r.get("best_ns_per_all_rows") or r["best_ns_per_row"]

udfs = sorted(ns["Codon (Patched)"], key=lambda u: ns["Codon (Patched)"][u])


def fmt(v):
    if v >= 1e6:
        return f"{v / 1e6:.1f} ms"
    if v >= 1e3:
        return f"{v / 1e3:.1f} µs"
    return f"{v:.0f} ns"



rows_all = {r["udf"]: r["rows"] for r in rows("E79-runner.jsonl")}
# CPython and PyPy from E187 (one run, best pass, rows without NULL); rescaled to all rows of the runner
E187 = "/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/peaceful-shannon-b2387e/nes-python-udf/benchmark/results/E187/interpreters.jsonl"
cpython, ns["PyPy"], seen = {}, {}, set()
for r in map(json.loads, open(E187)):
    target = cpython if r["interpreter"] == "CPython" else ns["PyPy"]
    target[r["udf"]] = r["best_ns_per_row"] * r["rows"] / rows_all[r["udf"]]
# converttoeuro and log_10 have 448 rows: 20 passes are too few (PyPy not warm, one slow CPython run); the repeat with 200
# passes, three runs, best of them
for r in map(json.loads, open(E187.replace("interpreters.jsonl", "repeat_small.jsonl"))):
    target = cpython if r["interpreter"] == "CPython" else ns["PyPy"]
    key = (id(target), r["udf"])
    value = r["best_ns_per_row"] * r["rows"] / rows_all[r["udf"]]
    target[r["udf"]] = value if key not in seen else min(target[r["udf"]], value)
    seen.add(key)
# HiPy from E190: HiPy's MLIR lowered with LingoDB's passes, called in a runner-style loop (no query), best round / rows,
# rows without NULL; rescaled to all rows of the runner. A UDF whose results differ from CPython's is drawn hollow and left
# out of the mean.
E190 = E187.replace("E187/interpreters.jsonl", "E190/hipy_runner.jsonl")
ns["HiPy"], wrong = {}, {"HiPy": set()}
for r in map(json.loads, open(E190)):
    if "best_ns_per_row" in r:
        ns["HiPy"][r["udf"]] = r["best_ns_per_row"] * r["rows"] / rows_all[r["udf"]]
        if r["mismatches"]:
            wrong["HiPy"].add(r["udf"])
ORDER = ["Codon (Patched)", "Numba", "PyPy", "HiPy", "Babelfish", "LPython"]
COL["PyPy"] = "#8a5cd1"
COL["HiPy"] = "#c2417a"

OUTLIER = 3
fig, ax = plt.subplots(figsize=(9, 8.0), dpi=200)
rng = np.random.default_rng(1)
labels, points = [], []
for i, c in enumerate(ORDER):
    names = [u for u in udfs if u in ns[c] and u in cpython]
    speedups = [cpython[u] / ns[c][u] for u in names]
    bad = wrong.get(c, set())
    good = [v for u, v in zip(names, speedups) if u not in bad]
    gm = math.exp(sum(map(math.log, good)) / len(good))
    ax.barh(i, gm - 1, left=1, height=0.6, color=COL[c], alpha=0.35, zorder=2)  # from the CPython line to the mean
    ys = i + rng.uniform(-0.18, 0.18, len(speedups))
    hollow = [u in bad for u in names]
    ax.scatter([v for v, h in zip(speedups, hollow) if not h], [y for y, h in zip(ys, hollow) if not h], s=16, color=COL[c],
               zorder=3)
    ax.scatter([v for v, h in zip(speedups, hollow) if h], [y for y, h in zip(ys, hollow) if h], s=16, facecolors="white",
               edgecolors=COL[c], linewidths=1, zorder=3)
    # outliers: more than OUTLIER times away from the geometric mean, labelled with the UDF name
    for u, v, y in zip(names, speedups, ys):
        if max(v / gm, gm / v) > OUTLIER or u in bad:
            points.append((u, v, y, i))
    notes = [f"hollow: {len(bad & set(names))} with wrong results"] if bad & set(names) else []
    if len(names) < len(udfs):
        notes.append(f"{len(udfs) - len(names)} not supported")
    extra = "; " + "\n".join(notes) if notes else ""
    ax.text(max(gm, 1), i - 0.33, f"geo. mean {gm:.1f}x ({len(good)} UDFs{extra})", fontsize=8, color=INK, ha="left",
            va="bottom", linespacing=1.1)
    print(f"{c:16} geo. mean {gm:6.2f}x  min {min(speedups):7.2f}x  max {max(speedups):7.1f}x  n {len(speedups)}")
ax.axvline(1, color=INK, lw=1, zorder=4)
ax.set_xlim(0.012, 40)


def place_labels():
    """Each outlier's name above or below its dot, at the first slot where it overlaps no other text; a thin line joins a
    name that moved away from its dot."""
    renderer = fig.canvas.get_renderer()
    taken = [t.get_window_extent(renderer).expanded(1.05, 1.2) for t in ax.texts]
    slots = [(0, -0.27), (0, 0.27), (0, -0.39), (0, 0.39), (-1, -0.27), (1, -0.27), (-1, 0.27), (1, 0.27), (0, -0.51), (0, 0.51)]
    for u, v, y, i in sorted(points, key=lambda p: (p[3], p[1])):
        for shift, dy in slots:
            x = v * (1.25 ** shift)
            text = ax.text(x, i + dy, u, fontsize=6.5, color=MUTED, ha="center", va="center", zorder=5)
            box = text.get_window_extent(renderer).expanded(1.05, 1.2)
            if not any(box.overlaps(other) for other in taken):
                break
            text.remove()
        else:
            text = ax.text(x, i + dy, u, fontsize=6.5, color=MUTED, ha="center", va="center", zorder=5)
        taken.append(text.get_window_extent(renderer))
        edge = i + dy + (0.05 if dy < 0 else -0.05)
        ax.plot([v, x], [y, edge], color=MUTED, lw=0.4, zorder=2.5)


ax.text(1.03, -0.62, "CPython", fontsize=8, color=INK)
ax.set_ylim(len(ORDER) - 0.4, -0.8)
ax.set_xscale("log")
ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:g}x"))
ax.set_yticks(range(len(ORDER)), ORDER, fontsize=10)
ax.set_xlabel("speed-up over CPython (time per row), log scale; right of the line is faster", fontsize=9, color=MUTED)
ax.grid(axis="x", color=GRID, zorder=0)
ax.tick_params(colors=MUTED, labelsize=8)
ax.tick_params(axis="y", length=0, colors=INK)
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
fig.suptitle("How much faster than CPython? One dot per UDFBench UDF", x=0.01, ha="left", fontsize=13,
             fontweight="bold")
fig.tight_layout()
place_labels()  # after the scales and the layout are final, so that the text extents are right
for ext in ("png", "svg"):
    fig.savefig(os.path.join(OUT, f"17b-udfbench-relative-to-cpython.{ext}"), facecolor="white")
plt.close(fig)
