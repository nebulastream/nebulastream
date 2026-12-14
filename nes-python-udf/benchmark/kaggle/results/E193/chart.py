# /// script
# requires-python = ">=3.11"
# dependencies = ["matplotlib"]
# ///
"""E193 chart: cold Codon compile time of the 18 Python UDFs of the Kaggle M5 query, by phase.

Left: each UDF alone in a fresh process (stdlib load + its imports + the UDF). Right: all UDFs in one process, in the order of
the query (the first loads the stdlib, later ones reuse the base state). Mean of the measured runs (run 0 is the warm-up).
Run: uv run chart.py
"""
import collections
import json
import os
import statistics

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
INK, MUTED, GRID = "#0b0b0b", "#52514e", "#e1e0d9"
GROUPS = [("stdlib load", ["stdlib load"], "#898781"),
          ("parse + type check", ["parse + type check"], "#2a78d6"),
          ("Codon IR passes", ["Codon IR passes"], "#6250d6"),
          ("LLVM IR + link", ["LLVM IR", "link base", "link other", "remove unused"], "#1baf7a"),
          ("LLVM O1", ["LLVM O1"], "#eb6834"),
          ("restore + extend base", ["restore", "extend base"], "#e87ba4"),
          ("other", None, "#d3d1c7")]


def load():
    records = [json.loads(line) for line in open(os.path.join(HERE, os.environ.get("E193_DATA", "compiles.jsonl")))]
    # all_in_order run 2: from the 12th compile on, other work loaded the machine (load 76 at the end, compiles up to 70 % slower than
    # runs 0 and 1). So the order uses run 1 only; the isolated tests use runs 1 and 2 (they differ by 0.7 % median).
    return [r for r in records if not r["warmup"] and not (r["test"] == "all_in_order.test" and r["run"] == 2)]


def name_of(record):
    return record["symbol"] if record["test"] == "all_in_order.test" else record["test"].removesuffix(".test")


def phases(records):
    """Mean seconds per phase group over the records."""
    out = {}
    named = {p for _, ps, _ in GROUPS if ps for p in ps}
    for label, names, _ in GROUPS:
        values = []
        for r in records:
            ph = r["phases_ms"]
            if names is None:
                values.append((r["total_ms"] - sum(v for k, v in ph.items() if k in named)) / 1e3)
            else:
                values.append(sum(ph.get(n, 0) for n in names) / 1e3)
        out[label] = statistics.fmean(values)
    return out


def main():
    records = load()
    alone = collections.defaultdict(list)
    for r in records:
        if r["test"] != "all_in_order.test":
            alone[name_of(r)].append(r)
    ordered = collections.defaultdict(list)
    for r in records:
        if r["test"] == "all_in_order.test":
            ordered[r["process_index"]].append(r)
    order_sql = [line.split()[2 if line.startswith("CREATE FUNCTION") else 3].split("(")[0]
                 for line in open(os.path.join(HERE, "all_in_order.test")) if line.startswith("CREATE") and "FUNCTION" in line]

    names = sorted(alone, key=lambda n: statistics.fmean(r["total_ms"] for r in alone[n]))
    fig, (left, right) = plt.subplots(1, 2, figsize=(14, 7.5), dpi=200, sharey=False, gridspec_kw={"wspace": 0.55})
    for ax, labels, groups, title in (
            (left, names, [alone[n] for n in names], "Each UDF alone, cold (new process)"),
            (right, [order_sql[i - 1] if i - 1 < len(order_sql) else str(i) for i in sorted(ordered)][::-1],
             [ordered[i] for i in sorted(ordered)][::-1], "All UDFs in one process, in the order of the query")):
        for y, recs in enumerate(groups):
            left_edge = 0.0
            for (label, _, color), value in zip(GROUPS, phases(recs).values()):
                ax.barh(y, value, left=left_edge, color=color, height=0.7, edgecolor="white", linewidth=0.5,
                        label=label if y == 0 else None)
                left_edge += value
            ax.text(left_edge, y, f" {left_edge:.1f} s", va="center", fontsize=7.5, color=INK)
        ax.set_yticks(range(len(labels)), labels, fontsize=8.5)
        ax.set_title(title, loc="left", fontsize=10.5, color=INK)
        ax.grid(axis="x", color=GRID, zorder=0)
        ax.set_axisbelow(True)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        ax.tick_params(colors=MUTED, labelsize=8)
        ax.set_xlabel("seconds", fontsize=8.5, color=MUTED)
        print(title)
        for label, recs in zip(labels, groups):
            print(f"  {label:20} {statistics.fmean(r['total_ms'] for r in recs) / 1e3:7.2f} s  "
                  + " ".join(f"{k} {v:.2f}" for k, v in phases(recs).items()))
    total_ordered = sum(statistics.fmean(r["total_ms"] for r in ordered[i]) for i in ordered) / 1e3
    total_alone = sum(statistics.fmean(r["total_ms"] for r in alone[n]) for n in alone) / 1e3
    print(f"sum alone {total_alone:.1f} s, sum in order {total_ordered:.1f} s")
    right.text(1.0, -0.1, f"Sum of all compiles: {total_ordered:.1f} s in one process ({total_alone:.1f} s when each is alone)",
               transform=right.transAxes, ha="right", fontsize=8.5, color=MUTED)
    left.legend(frameon=False, fontsize=8, loc="lower right")
    fig.suptitle("Kaggle M5 query: cold Codon compile time of its 18 Python UDFs", x=0.01, ha="left", fontsize=12.5,
                 fontweight="bold", color=INK)
    fig.savefig(os.path.join(HERE, "compile_times.png"), bbox_inches="tight", facecolor="white")


if __name__ == "__main__":
    main()
