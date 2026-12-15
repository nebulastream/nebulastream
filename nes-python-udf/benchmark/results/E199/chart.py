# /// script
# requires-python = ">=3.11"
# dependencies = ["matplotlib"]
# ///
"""E199: what Tuplex 0.3.6 does with the UDFs of the coverage sets. One bar per corpus, split by outcome:
compiled and equal to CPython, compiled with a different result, run in CPython (Tuplex's fallback: it could not parse or
type the UDF), rejected (the query fails), crash. Compiled: Tuplex logged no fallback and no error.
Synthetic: synthetic-tuplex.jsonl (codon_diff.py --compiler Tuplex --ascii-rows). UDFBench: udfbench-tuplex.jsonl.
Writes outcomes.png and prints the numbers. Run: uv run chart.py"""
import collections
import json
import os
import statistics

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
INK, MUTED, GRID = "#0b0b0b", "#52514e", "#e1e0d9"
OUTCOMES = [("Compiled, equal to CPython", "#2a78d6"), ("Compiled, other result", "#9ec5f0"),
            ("Runs in CPython (fallback)", "#c98a00"), ("Rejected", "#b9b7ad"), ("Crash", "#d6455d")]


def synthetic():
    groups = {"Synthetic: builtins": collections.Counter(), "Synthetic: programs": collections.Counter()}
    compile_ms = []
    for line in open(os.path.join(HERE, "synthetic-tuplex.jsonl")):
        r = json.loads(line)
        runner = r.get("runner") or {}
        group = "Synthetic: programs" if "/programs/" in r["case"] else "Synthetic: builtins"
        if r["status"] == "crash":
            outcome = "Crash"
        elif r["status"] in ("ok", "diff") and runner.get("fallback"):
            outcome = "Runs in CPython (fallback)"
        elif r["status"] == "ok":
            outcome = "Compiled, equal to CPython"
        elif r["status"] == "diff":
            outcome = "Compiled, other result"
        else:
            outcome = "Rejected"
        groups[group][outcome] += 1
        if outcome.startswith("Compiled"):
            compile_ms.append(runner["compile_ms"])
    return groups, compile_ms


def udfbench():
    groups = {"UDFBench, unchanged": collections.Counter(), "UDFBench, no annotations": collections.Counter()}
    for line in open(os.path.join(HERE, "udfbench-tuplex.jsonl")):
        r = json.loads(line)
        group = "UDFBench, unchanged" if r.get("variant", "unchanged") == "unchanged" else "UDFBench, no annotations"
        if r.get("return_code") in (134, 139):
            outcome = "Crash"
        elif "error" in r or r.get("errors") and not r.get("fallback") or not r.get("results") and not r.get("fallback"):
            outcome = "Rejected"
        elif r.get("fallback"):
            outcome = "Runs in CPython (fallback)"
        else:
            outcome = "Compiled, equal to CPython" if r.get("equal") else "Compiled, other result"
        groups[group][outcome] += 1
    return groups


def main():
    groups, compile_ms = synthetic()
    groups |= udfbench()
    for name, counts in groups.items():
        print(f"{name:28} " + "  ".join(f"{o}: {counts.get(o, 0)}" for o, _ in OUTCOMES) + f"  (of {sum(counts.values())})")
    print(f"compile time of the compiled synthetic cases: median {statistics.median(compile_ms):.0f} ms, "
          f"max {max(compile_ms):.0f} ms, n={len(compile_ms)}")

    fig, ax = plt.subplots(figsize=(10, 4.2), dpi=150)
    names = list(groups)[::-1]
    for y, name in enumerate(names):
        counts, total, left = groups[name], sum(groups[name].values()), 0.0
        for outcome, color in OUTCOMES:
            share = counts.get(outcome, 0) / total * 100
            if share:
                ax.barh(y, share - 0.4, left=left + 0.2, height=0.62, color=color, edgecolor="none")
                if share >= 6:
                    dark = color in ("#2a78d6", "#d6455d")
                    ax.text(left + share / 2, y, str(counts[outcome]), ha="center", va="center", fontsize=9,
                            color="white" if dark else INK)
            left += share
        ax.text(101, y, f"n = {total}", va="center", fontsize=9, color=MUTED)
    ax.set_yticks(range(len(names)), names, fontsize=10, color=INK)
    ax.set_xlim(0, 110)
    ax.set_xticks(range(0, 101, 25), [f"{t} %" for t in range(0, 101, 25)], fontsize=9, color=MUTED)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(length=0)
    handles = [plt.Rectangle((0, 0), 1, 1, color=c) for _, c in OUTCOMES]
    ax.legend(handles, [o for o, _ in OUTCOMES], ncol=5, loc="upper left", bbox_to_anchor=(0, -0.1), frameon=False,
              fontsize=8.5, handlelength=1.2, columnspacing=1.2)
    fig.suptitle("Tuplex 0.3.6: which UDFs it compiles", x=0.01, ha="left", fontsize=13, color=INK, fontweight="bold")
    fig.text(0.01, 0.84, f"Compile time of the compiled synthetic UDFs: median {statistics.median(compile_ms):.0f} ms "
             f"(plus 4.1 s for tuplex.Context once per process).\nSynthetic rows: ASCII strings only, because Tuplex fails "
             f"on other strings.", fontsize=8.5, color=MUTED, ha="left")
    fig.tight_layout(rect=(0, 0, 1, 0.83))
    fig.savefig(os.path.join(HERE, "outcomes.png"))


if __name__ == "__main__":
    main()
