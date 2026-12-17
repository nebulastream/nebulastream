# /// script
# requires-python = ">=3.11"
# dependencies = ["matplotlib"]
# ///
"""E203: Codon (Patched) and Tuplex on the 40 Tuplex benchmark UDFs. Per UDF the speed-up over CPython 3.11 (the UDF on
prepared rows, median of the E201 rounds), time per row without compile: Tuplex from E201 (fast + slow path), Codon from
codon.jsonl (nes-python-udf-runner, median of 5 timed rounds; it calls case_entry, which also builds the row dict).
Sorted by Codon time / Tuplex time. Writes speedup.png and table.txt. Run: uv run chart.py"""
import json
import os
import statistics

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
from matplotlib.ticker import FixedLocator, NullFormatter

HERE = os.path.dirname(os.path.abspath(__file__))
INK, MUTED, GRID, CODON, TUPLEX = "#0b0b0b", "#52514e", "#e1e0d9", "#2a78d6", "#eb6834"


def main():
    codon = {}
    for line in open(os.path.join(HERE, "codon.jsonl")):
        r = json.loads(line)
        codon[r["case"]] = r
    for name in os.listdir(HERE):
        if name.startswith("recheck_"):  # the equality check of the FLOAT64 cases after the harness fix
            r = json.loads(open(os.path.join(HERE, name)).read())
            codon[r["case"]]["equal"] = r["equal"]
    tuplex = {}
    for line in open(os.path.join(HERE, "..", "E201", "literature.jsonl")):
        r = json.loads(line)
        tuplex.setdefault(r["case"], []).append(r)
    rows = {}
    for case, r in codon.items():
        assert r["equal"] and r["runner_rc"] == 0, case
        t = tuplex[case]
        rows[case.removeprefix("tuplex_").removesuffix(".py")] = {
            "cpython": statistics.median(x["cpython_ns"] for x in t), "cpython_entry": r["cpython_entry_ns"],
            "tuplex": statistics.median(x["tuplex_exec_ns"] for x in t), "codon": r["codon"]["median_ns_per_row"],
            "codon_compile_ms": r["codon"]["compile_ms"], "tuplex_compile_ms": statistics.median(x["compile_ms"] for x in t)}
    names = sorted(rows, key=lambda n: rows[n]["tuplex"] / rows[n]["codon"])
    lines = [f"{'udf':32s} {'CPython':>8s} {'CPy entry':>9s} {'Tuplex':>8s} {'Codon':>8s} {'Tuplex x':>8s} {'Codon x':>8s} "
             f"{'Codon/Tuplex':>12s} {'Codon cmp ms':>12s} {'Tuplex cmp ms':>13s}"]
    for n in names:
        r = rows[n]
        lines.append(f"{n:32s} {r['cpython']:8.0f} {r['cpython_entry']:9.0f} {r['tuplex']:8.0f} {r['codon']:8.0f} "
                     f"{r['cpython'] / r['tuplex']:8.2f} {r['cpython'] / r['codon']:8.2f} {r['codon'] / r['tuplex']:12.2f} "
                     f"{r['codon_compile_ms']:12.0f} {r['tuplex_compile_ms']:13.0f}")
    def summary(label, values):
        return (f"{label}: median {statistics.median(values):.2f}, geo. mean {statistics.geometric_mean(values):.2f}, "
                f"min {min(values):.2f}, max {max(values):.2f}")
    lines += [summary("Tuplex speed-up over CPython", [rows[n]["cpython"] / rows[n]["tuplex"] for n in names]),
              summary("Codon speed-up over CPython", [rows[n]["cpython"] / rows[n]["codon"] for n in names]),
              summary("Codon speed-up over CPython case_entry", [rows[n]["cpython_entry"] / rows[n]["codon"] for n in names]),
              summary("Codon time / Tuplex time", [rows[n]["codon"] / rows[n]["tuplex"] for n in names]),
              f"Codon faster than Tuplex: {sum(rows[n]['codon'] < rows[n]['tuplex'] for n in names)} of {len(names)}",
              summary("Codon compile ms", [rows[n]["codon_compile_ms"] for n in names]),
              summary("Tuplex compile ms", [rows[n]["tuplex_compile_ms"] for n in names])]
    open(os.path.join(HERE, "table.txt"), "w").write("\n".join(lines) + "\n")
    print("\n".join(lines))

    fig, ax = plt.subplots(figsize=(9.5, 0.36 * len(names) + 2.2), dpi=160)
    h = 0.38
    for offset, key, color in ((-h / 2 - 0.02, "tuplex", TUPLEX), (h / 2 + 0.02, "codon", CODON)):
        speedups = [rows[n]["cpython"] / rows[n][key] for n in names]
        ax.barh([i + offset for i in range(len(names))], [s - 1 for s in speedups], left=1, height=h, color=color)
    ax.axvline(1, color=MUTED, linewidth=1)
    ax.set_xscale("log")
    ticks = [0.25, 0.5, 1, 2, 4, 8]
    ax.xaxis.set_major_locator(FixedLocator(ticks))
    ax.xaxis.set_minor_formatter(NullFormatter())
    ax.set_xticklabels([f"{t:g}×" for t in ticks])
    ax.set_xlim(0.3, 10)
    ax.set_ylim(-0.7, len(names) - 0.3)
    ax.legend(handles=[Patch(color=CODON, label="Codon (Patched)"), Patch(color=TUPLEX, label="Tuplex 0.3.6")],
              loc="lower right", frameon=False, fontsize=8, labelcolor=INK)
    cases = os.path.join(HERE, "..", "..", "..", "..", "nes-systests", "udf", "pyudfs", "real_udfs", "literature")
    dumps = {n for n in names if "json.dumps" in open(os.path.join(cases, f"tuplex_{n}.py")).read()}
    ax.set_yticks(range(len(names)), [n + " *" if n in dumps else n for n in names], color=INK, fontsize=8)
    ax.set_xlabel("Speed-up over CPython (time per row, log scale; left of 1×: slower)", color=MUTED, fontsize=8.5)
    ax.tick_params(axis="x", colors=MUTED, labelsize=8)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    faster = sum(rows[n]["codon"] < rows[n]["tuplex"] for n in names)
    fig.suptitle("Codon (Patched) and Tuplex on the UDFs of the Tuplex benchmarks", x=0.01, ha="left", fontsize=12,
                 color=INK)
    ax.set_title(f"All 40 compile in both and give the CPython results. Codon is faster in {faster} of 40 (top: largest\n"
                 "Codon lead). Time per row without compile time. * Codon also turns the dict result into JSON per row.",
                 loc="left", fontsize=8.5, color=MUTED)
    fig.tight_layout()
    fig.savefig(os.path.join(HERE, "speedup.png"))


if __name__ == "__main__":
    main()
