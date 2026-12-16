# /// script
# requires-python = ">=3.11"
# dependencies = ["matplotlib"]
# ///
"""E201: Tuplex 0.3.6 on its own benchmark UDFs (40, real_udfs/literature/tuplex_*). One bar per UDF that Tuplex
compiled with the CPython results in all rounds: the speed-up of Tuplex over CPython, time per row, median of the
rounds (CPython: the UDF on prepared rows; Tuplex: fast + slow path of its stages, without compile). UDFs that were
not compiled or gave other results are listed under the chart. Writes speedup.png and table.txt. Run: uv run chart.py"""
import collections
import json
import os
import statistics

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
from matplotlib.ticker import FixedLocator, NullFormatter

HERE = os.path.dirname(os.path.abspath(__file__))
INK, MUTED, GRID, BAR, REGEX = "#0b0b0b", "#52514e", "#e1e0d9", "#2a78d6", "#c98a00"
CASES = os.path.join(HERE, "..", "..", "..", "..", "nes-systests", "udf", "pyudfs", "real_udfs", "literature")


def outcome(r):
    if r.get("return_code") in (134, 139) or "rows" not in r and "error" not in r:
        return "crash"
    if "error" in r or r.get("errors"):
        return "error"
    if r.get("fallback"):
        return "fallback"
    return "ok" if r.get("equal") else "other result"


def main():
    runs = collections.defaultdict(list)
    for line in open(os.path.join(HERE, "literature.jsonl")):
        r = json.loads(line)
        runs[r["case"].removesuffix(".py").removeprefix("tuplex_")].append(r)
    good, bad = {}, {}
    for name, rs in runs.items():
        outcomes = collections.Counter(outcome(r) for r in rs)
        if outcomes == {"ok": len(rs)}:
            good[name] = {k: statistics.median(r[k] for r in rs) for k in
                          ("cpython_ns", "tuplex_exec_ns", "tuplex_collect_ns", "compile_ms")}
            good[name]["spread"] = (min(r["tuplex_exec_ns"] for r in rs), max(r["tuplex_exec_ns"] for r in rs))
        else:
            r = next(r for r in rs if outcome(r) != "ok")
            detail = (r.get("errors") or [r.get("error", "")])[0] if outcome(r) == "error" else \
                r.get("first_difference") if outcome(r) == "other result" else ""
            bad[name] = (dict(outcomes), str(detail)[:110])
    names = sorted(good, key=lambda n: good[n]["cpython_ns"] / good[n]["tuplex_exec_ns"])
    lines = [f"{'udf':32s} {'CPython ns':>10s} {'Tuplex ns':>10s} {'speed-up':>8s} {'collect ns':>10s} {'compile ms':>10s} "
             f"{'Tuplex min-max':>15s}"]
    for n in names:
        g = good[n]
        lines.append(f"{n:32s} {g['cpython_ns']:10.1f} {g['tuplex_exec_ns']:10.1f} {g['cpython_ns'] / g['tuplex_exec_ns']:8.2f} "
                     f"{g['tuplex_collect_ns']:10.1f} {g['compile_ms']:10.1f} {g['spread'][0]:7.0f}-{g['spread'][1]:<7.0f}")
    speedups = [good[n]["cpython_ns"] / good[n]["tuplex_exec_ns"] for n in names]
    if speedups:
        lines.append(f"compiled with CPython results: {len(names)} of {len(runs)}; speed-up median {statistics.median(speedups):.2f}, "
                     f"geo. mean {statistics.geometric_mean(speedups):.2f}, min {min(speedups):.2f}, max {max(speedups):.2f}")
    for n, (outcomes, detail) in sorted(bad.items()):
        lines.append(f"NOT OK {n}: {outcomes} {detail}")
    open(os.path.join(HERE, "table.txt"), "w").write("\n".join(lines) + "\n")
    print("\n".join(lines))

    fig, ax = plt.subplots(figsize=(9, 0.3 * len(names) + 2.2), dpi=160)
    regex = {n for n in names if any(f"re.{f}(" in open(os.path.join(CASES, f"tuplex_{n}.py")).read()
                                     for f in ("search", "match", "sub"))}
    # bars from 1x: to the right faster than CPython, to the left slower
    ax.barh(range(len(names)), [s - 1 for s in speedups], left=1, height=0.62,
            color=[REGEX if n in regex else BAR for n in names])
    ax.axvline(1, color=MUTED, linewidth=1)
    ax.set_xscale("log")
    ticks = [0.25, 0.5, 1, 2, 4, 8]
    ax.xaxis.set_major_locator(FixedLocator(ticks))
    ax.xaxis.set_minor_formatter(NullFormatter())
    ax.set_xticklabels([f"{t:g}×" for t in ticks])
    ax.set_xlim(0.3, 10)
    ax.legend(handles=[Patch(color=BAR, label="string and number operations"),
                       Patch(color=REGEX, label="uses re.search or re.sub")], loc="lower right", frameon=False,
              fontsize=8, labelcolor=INK)
    ax.set_yticks(range(len(names)), names, color=INK, fontsize=8)
    for i, s in enumerate(speedups):
        ax.text(s * 1.06 if s >= 1 else s / 1.06, i, f"{s:.1f}×" if s >= 1 else f"{s:.2f}×", va="center",
                ha="left" if s >= 1 else "right", fontsize=7, color=MUTED)
    ax.set_xlabel("Speed-up of Tuplex over CPython (time per row, log scale; left of 1×: slower)", color=MUTED,
                  fontsize=8.5)
    ax.tick_params(axis="x", colors=MUTED, labelsize=8)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    fig.suptitle("Tuplex on the UDFs of its own benchmarks", x=0.01, ha="left", fontsize=12, color=INK)
    ax.set_title(f"{len(names)} of {len(runs)} UDFs compiled with the CPython results; Tuplex without compile time; "
                 "median of 3 runs", loc="left", fontsize=8.5, color=MUTED)
    if bad:
        fig.text(0.01, 0.005, "Not compiled or other result: " + ", ".join(sorted(bad)), fontsize=7.5, color=MUTED,
                 wrap=True)
    fig.tight_layout(rect=(0, 0.03 if bad else 0, 1, 1))
    fig.savefig(os.path.join(HERE, "speedup.png"))


if __name__ == "__main__":
    main()
