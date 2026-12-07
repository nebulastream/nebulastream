# /// script
# dependencies = ["matplotlib"]
# ///
"""The chart "Codon compile time per UDF, by phase" (E175) from the records of compile_order.py: one bar per compile in the order of the
test file, the mean of the measured runs, full scale and a zoom.

Usage: uv run compile_phases_chart.py RECORDS.jsonl TEST_NAME OUT.png [--labels "small UDF,title-case UDF,..."] [--zoom 1.6]
"""
import argparse
import os
import statistics
import sys

import matplotlib.pyplot as plt

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import compile_stats  # noqa: E402

PARTS = [("parse + type check", "#2c6fdb"), ("Codon IR passes", "#e8643c"), ("LLVM IR + link", "#1fb488"), ("LLVM optimize", "#eba200"),
         ("restore", "#e87fa8"), ("NES cleanup", "#f5c2d6"), ("extend base", "#6a4fd8"), ("stdlib load", "#7d7a73"),
         ("bitcode write + read", "#c9a77c"), ("prepare", "#b8b5ad")]
LEGEND = {"LLVM IR + link": "IR to LLVM + link base", "LLVM optimize": "LLVM O1 (with removing unused code)",
          "restore": "restore the compiler state", "NES cleanup": "NES cleanup of the module", "extend base": "add new modules to the base state",
          "stdlib load": "stdlib load (once per worker)", "prepare": "prepare (plugins, cache key, debug source)"}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("records")
    parser.add_argument("test")
    parser.add_argument("out")
    parser.add_argument("--labels", help="comma-separated, one per compile; default: the UDF symbols")
    parser.add_argument("--zoom", type=float, default=1.6)
    parser.add_argument("--title", default="Codon compile time per UDF, by phase")
    arguments = parser.parse_args()
    records = [r for r in compile_stats.read(arguments.records) if r.get("test") == arguments.test and not r.get("warmup")]
    positions = sorted({r["process_index"] for r in records})
    labels = arguments.labels.split(",") if arguments.labels else [next(r["symbol"] for r in records if r["process_index"] == p) for p in positions]
    names = [LEGEND.get(name, name) for name, _ in PARTS] + ["not listed"]
    colors = [color for _, color in PARTS] + ["#d6d4ce"]
    data = []
    for position in positions:
        runs = [r for r in records if r["process_index"] == position]
        values = [statistics.mean(compile_stats.group(r, name) for r in runs) / 1000 for name, _ in PARTS]
        values.append(statistics.mean(r["unlisted_ms"] + r["phases_ms"].get("cache load", 0.0) for r in runs) / 1000)
        data.append(values)
    run_count = len({r["run"] for r in records})
    fig, axes = plt.subplots(1, 2, figsize=(17, 1.2 + 0.72 * len(positions)), gridspec_kw={"width_ratios": [1.35, 1]})
    y = list(range(len(positions)))[::-1]
    for ax, limit in zip(axes, (None, arguments.zoom)):
        left = [0.0] * len(positions)
        for i, (name, color) in enumerate(zip(names, colors)):
            values = [d[i] for d in data]
            if limit is not None:
                values = [max(0.0, min(v, limit - l)) for v, l in zip(values, left)]
            ax.barh(y, values, left=left, color=color, label=name, edgecolor="white", linewidth=1.5, height=0.6)
            left = [l + v for l, v in zip(left, values)]
        for yy, d in zip(y, data):
            total = sum(d)
            if limit is not None and total > limit:
                ax.text(limit * 0.99, yy, f"{total:.2f} s →", va="center", ha="right", color="white", fontsize=10)
            else:
                ax.text(total + max(sum(x) for x in data) * (0.01 if limit is None else 0.003), yy, f"{total:.2f} s", va="center", fontsize=10)
        ax.grid(axis="x", color="#dddddd")
        ax.set_axisbelow(True)
        ax.spines[["top", "right"]].set_visible(False)
    axes[0].set_yticks(y)
    axes[0].set_yticklabels(labels[:len(positions)], fontsize=11)
    axes[1].set_yticks([])
    axes[1].set_xlim(0, arguments.zoom)
    axes[0].set_xlabel("seconds (full scale)")
    axes[1].set_xlabel(f"seconds (zoom: up to {arguments.zoom} s)")
    axes[0].legend(loc="lower right", fontsize=9, frameon=False)
    fig.suptitle(f"{arguments.title} ({len(positions)} compiles in one worker, in this order, mean of {run_count} runs)", fontsize=13)
    fig.tight_layout()
    fig.savefig(arguments.out, dpi=110)


if __name__ == "__main__":
    main()
