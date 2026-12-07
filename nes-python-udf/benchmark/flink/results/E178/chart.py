# /// script
# dependencies = ["matplotlib"]
# ///
"""E178 chart and summary: cost per row of the UDFBench scalar UDFs in PyFlink (thread, process) and NES (INLINE Codon, IN_PROCESS,
OUT_OF_PROCESS). Usage: uv run chart.py"""
import json
import math
import os

import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
VARIANTS = [("NES INLINE (Codon)", "nes_UdfBenchCodonNumba.jsonl", None, "#2c6fdb"),
            ("NES IN_PROCESS (CPython 3.14)", "nes_UdfBenchInProcess.jsonl", None, "#7fb2f0"),
            ("NES OUT_OF_PROCESS (CPython 3.14)", "nes_UdfBenchOutOfProcess.jsonl", None, "#b9d4f5"),
            ("Flink thread (CPython 3.12, PEMJA)", "flink.jsonl", "thread", "#e07b39"),
            ("Flink process (CPython 3.12, Beam)", "flink.jsonl", "process", "#f2b880")]


# artifact_charges has 448 rows (x10: 4,480): the difference of the two runs is a few ms, below the noise of a job start.
TOO_SMALL = {"converttoeuro", "log_10"}


def load():
    """The cost per row in µs of each UDF and variant; the last record of a UDF counts (a file may hold a failed earlier run)."""
    values = {}
    for name, file, mode, _ in VARIANTS:
        for line in open(os.path.join(HERE, file)):
            record = json.loads(line)
            if mode and record.get("mode") != mode:
                continue
            udf = record.get("udf") or record.get("source")
            if udf in TOO_SMALL:
                continue
            if record.get("ns_per_row") is not None and not math.isnan(record["ns_per_row"]):
                values.setdefault(udf, {})[name] = record["ns_per_row"] / 1000
    return values


def main():
    values = load()
    udfs = sorted(values, key=lambda u: values[u].get(VARIANTS[3][0], 0))
    names = [v[0] for v in VARIANTS]
    fig, ax = plt.subplots(figsize=(13, 0.42 * len(udfs) * len(names) / 2.2 + 1.5))
    height = 0.8 / len(names)
    for i, (name, _, _, color) in enumerate(VARIANTS):
        ys = [k + (len(names) / 2 - i - 0.5) * height for k in range(len(udfs))]
        ax.barh(ys, [max(values[u].get(name, 0), 1e-3) for u in udfs], height=height, color=color, label=name)
    ax.set_xscale("log")
    ax.set_yticks(range(len(udfs)))
    ax.set_yticklabels(udfs)
    ax.set_xlabel("cost per row (µs, log scale; best of 2 rounds, x10 minus tiny data)")
    ax.grid(axis="x", color="#dddddd", which="both")
    ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(loc="lower right", fontsize=9, frameon=False)
    ax.set_title("UDFBench scalar UDFs: cost per row, NES and PyFlink (one worker thread / parallelism 1, CPUs 8-15)")
    fig.tight_layout()
    fig.savefig(os.path.join(HERE, "cost_per_row.png"), dpi=110)

    common = [u for u in udfs if all(n in values[u] for n in names)]
    lines = [f"UDFs with all {len(names)} variants: {len(common)} of {len(udfs)} (left out, too few rows: {', '.join(sorted(TOO_SMALL))})", "",
             "| UDF | " + " | ".join(names) + " |", "|---" * (len(names) + 1) + "|"]
    for u in udfs:
        lines.append(f"| {u} | " + " | ".join(f"{values[u][n]:.1f}" if n in values[u] else "-" for n in names) + " |")
    lines.append("")
    for reference in (names[3], names[4]):
        for name in names[:3]:
            ratios = [values[u][reference] / values[u][name] for u in common if values[u][name] > 0]
            geometric = math.exp(sum(math.log(r) for r in ratios) / len(ratios))
            lines.append(f"{reference} / {name}: geometric mean {geometric:.2f}x, range {min(ratios):.2f}-{max(ratios):.2f}x")
    open(os.path.join(HERE, "summary.md"), "w").write("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
