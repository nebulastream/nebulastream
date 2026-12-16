# /// script
# requires-python = ">=3.11"
# dependencies = ["matplotlib"]
# ///
"""E200: time per row of the 13 UDFBench UDFs that run in Tuplex 0.3.6 after a hand rewrite (udfbench_tuplex/).
Three bars per UDF, median of the rounds in rewritten.jsonl: the original UDF in CPython, the rewrite in CPython, and
the rewrite in Tuplex (fast + slow path of its stages, without compile time). Log scale: the times span 0.1 to 2000 us.
Writes time_per_row.png and table.txt. Run: uv run chart.py"""
import collections
import json
import os
import statistics

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
INK, MUTED, GRID = "#0b0b0b", "#52514e", "#e1e0d9"
SERIES = [("cpython_original_ns", "CPython, original UDF", "#b9b7ad"),
          ("cpython_rewrite_ns", "CPython, rewrite", "#9ec5f0"),
          ("tuplex_exec_ns", "Tuplex, rewrite", "#2a78d6")]


def main():
    runs = collections.defaultdict(list)
    for line in open(os.path.join(HERE, "rewritten.jsonl")):
        r = json.loads(line)
        if r.get("equal") and not r.get("fallback") and "error" not in r:
            runs[r["udf"]].append(r)
    names = sorted(runs, key=lambda n: statistics.median(r["cpython_original_ns"] for r in runs[n]))
    med = {n: {k: statistics.median(r[k] for r in runs[n]) for k in
               ("cpython_original_ns", "cpython_rewrite_ns", "tuplex_exec_ns", "tuplex_collect_ns", "compile_ms")}
           for n in names}
    lines = [f"{'udf':17s} {'rounds':>6s} {'rows':>8s} {'non-ascii':>9s} {'CPy orig ns':>11s} {'CPy rewr ns':>11s} "
             f"{'Tuplex ns':>10s} {'collect ns':>10s} {'orig/Tuplex':>11s} {'rewr/Tuplex':>11s} {'compile ms':>10s}"]
    for n in names:
        m, r0 = med[n], runs[n][0]
        lines.append(f"{n:17s} {len(runs[n]):6d} {r0['rows']:8d} {r0['rows_non_ascii_left_out']:9d} "
                     f"{m['cpython_original_ns']:11.1f} {m['cpython_rewrite_ns']:11.1f} {m['tuplex_exec_ns']:10.1f} "
                     f"{m['tuplex_collect_ns']:10.1f} {m['cpython_original_ns'] / m['tuplex_exec_ns']:11.2f} "
                     f"{m['cpython_rewrite_ns'] / m['tuplex_exec_ns']:11.2f} {m['compile_ms']:10.1f}")
    spread = {n: (min(r["tuplex_exec_ns"] for r in runs[n]), max(r["tuplex_exec_ns"] for r in runs[n])) for n in names}
    lines.append("Tuplex ns per row, min-max over rounds: " + ", ".join(f"{n} {a:.0f}-{b:.0f}" for n, (a, b) in spread.items()))
    open(os.path.join(HERE, "table.txt"), "w").write("\n".join(lines) + "\n")
    print("\n".join(lines))

    fig, ax = plt.subplots(figsize=(10, 0.55 * len(names) + 1.8), dpi=160)
    height = 0.26
    for i, (key, label, color) in enumerate(SERIES):
        ys = [j + (i - 1) * (height + 0.02) for j in range(len(names))]
        ax.barh(ys, [med[n][key] / 1000 for n in names], height=height, color=color, label=label, edgecolor="white",
                linewidth=1)
    ax.set_xscale("log")
    ax.set_yticks(range(len(names)), names, color=INK, fontsize=9)
    ax.invert_yaxis()
    ax.set_xlabel("Time per row (µs, log scale)", color=MUTED, fontsize=9)
    ax.tick_params(axis="x", colors=MUTED, labelsize=8)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.legend(loc="upper right", frameon=False, fontsize=8, labelcolor=INK)
    fig.suptitle("UDFBench UDFs rewritten for Tuplex: time per row", x=0.01, ha="left", fontsize=12, color=INK)
    ax.set_title("13 of 25 UDFs could be rewritten; ASCII rows only; Tuplex without compile time; median of 3 runs",
                 loc="left", fontsize=8.5, color=MUTED)
    fig.tight_layout()
    fig.savefig(os.path.join(HERE, "time_per_row.png"))


if __name__ == "__main__":
    main()
