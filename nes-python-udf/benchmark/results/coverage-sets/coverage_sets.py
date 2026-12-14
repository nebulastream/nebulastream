# /// script
# requires-python = ">=3.11"
# dependencies = ["matplotlib"]
# ///
"""Coverage sets of the UDF compilers and the mean compile time of each system in each set.

Two corpora, each its own chart:
- UDFBench: the 25 scalar UDFs. Codon (Patched) compile in NES (E178), Numba compile in NES (E152-nes-numba),
  LPython standalone compile (E80), Babelfish query setup + JIT warm-up (E81: setup_ms + (first round - median round)
  x rows). PyPy: E189 default JIT, setup + (first pass - median pass). HiPy: front end + LingoDB lowering, opt/llc -O3, no query (E192, HiPy runner).
- Synthetic: the differential test cases, 222 builtins + 80 programs (the Codon bug repros are left out). Coverage:
  status ok or diff (the system compiles the case and runs all rows). Codon (Patched) E154 (PYTHON_COMPAT), Numba E152,
  LPython and Babelfish E85, HiPy (LingoDB HiPy, /data-ssd/lukas/lingodb-hipy/harness/difftests). Compile time, one
  fresh process per case: Codon and Numba compile_ms + jit_ms of nes-python-udf-runner (E154, E152); LPython compile,
  HiPy CREATE FUNCTION + first query, Babelfish setup + JIT warm-up of a sample (E184).
A set is an exact membership pattern: the UDFs that exactly these systems cover.
A third chart (synthetic-coverage-sets-forced) adds PyPy and uses the forced JIT compile of E189 for Babelfish and PyPy.
Run: uv run coverage_sets.py
"""
import collections
import json
import os
import statistics

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.dirname(HERE)
HIPY = "/data-ssd/lukas/lingodb-hipy/harness/difftests/results-hipy-diff.jsonl"
INK, MUTED, GRID, OFF = "#0b0b0b", "#52514e", "#e1e0d9", "#d3d1c7"
COLORS = {"Codon (Patched)": "#2a78d6", "Numba": "#eb6834", "Babelfish": "#1baf7a", "LPython": "#6250d6", "HiPy": "#e87ba4",
          "PyPy": "#c98a00"}


def rows(name):
    return [json.loads(line) for line in open(name if os.path.isabs(name) else os.path.join(RESULTS, name))]


def udfbench(forced=False):
    """forced: Babelfish and PyPy with a forced early JIT compile (E189), time to full speed."""
    covered, seconds = {}, collections.defaultdict(dict)
    for r in rows("E178-UdfBenchCodonNumba.jsonl"):
        seconds["Codon (Patched)"][r["udf"]] = r["compile_ms"] / 1e3
    for r in rows("E152-nes-numba.jsonl"):
        if r["return_code"] == 0:
            seconds["Numba"][r["udf"]] = r["compile_ms"] / 1e3
    for r in rows("E80-lpython.jsonl"):
        if r["supported"]:
            seconds["LPython"][r["udf"]] = r["compile_ms"] / 1e3
    for r in rows("E81-babelfish.jsonl"):
        if r["return_code"] == 0:
            warmup = max(0.0, r["first_round_ns_per_row"] - r["median_ns_per_row"]) * r["rows"] / 1e9
            seconds["Babelfish"][r["udf"]] = r["setup_ms"] / 1e3 + warmup
    for system, values in seconds.items():
        covered[system] = set(values)
    # HiPy without a LingoDB query (E192 of the session on claude/peaceful-shannon-b2387e, commit c7168690b5, copied to
    # E192-hipy_runner.jsonl): HiPy front end (compile.py) + LingoDB lowering, opt -O3, llc -O3; each step its own process
    for r in rows(os.path.join(HERE, "E192-hipy_runner.jsonl")):
        if "hipy_ms" in r and "lower_ms" in r:
            seconds["HiPy"][r["udf"]] = (r["hipy_ms"] + r["lower_ms"]) / 1e3
    # PyPy (E189, default JIT): time to full speed = setup (imports, UDF module, rows) + (first pass - median pass)
    for r in rows(os.path.join(RESULTS, "E189", "udfbench-pypy-forced.jsonl" if forced else "udfbench-pypy.jsonl")):
        if "setup_ms" in r:
            seconds["PyPy"][r["udf"]] = (r["setup_ms"] + r["warmup_extra_ms"]) / 1e3
    covered = {system: set(values) for system, values in seconds.items()}
    if forced:
        # Babelfish forced (E189): setup + (first round - median round) x rows; stem did not finish in 900 s (n/m)
        seconds["Babelfish"] = {}
        for r in rows(os.path.join(RESULTS, "E189", "udfbench-babelfish-forced.jsonl")):
            if r.get("return_code") == 0 and "setup_ms" in r:
                warmup = max(0.0, r["first_round_ns_per_row"] - r["median_ns_per_row"]) * r["rows"] / 1e9
                seconds["Babelfish"][r["udf"]] = r["setup_ms"] / 1e3 + warmup
    universe = set(r["udf"] for r in rows("E81-babelfish.jsonl"))
    return universe, covered, seconds, ["Codon (Patched)", "Numba", "Babelfish", "LPython", "HiPy", "PyPy"]


def synthetic(forced=False, correct=False):
    """forced: Babelfish and PyPy with a forced early JIT compile (E189), time to full speed; PyPy added (coverage E185)."""
    def key(case):
        group = "programs" if "/programs/" in case else "repros" if "/repros/" in case else "builtins"
        return group, os.path.basename(case)

    sources = {"Codon (Patched)": "E154-diff-codon-compat.jsonl", "Numba": "E152-diff-numba.jsonl",
               "Babelfish": "E85-diff-babelfish.jsonl", "LPython": "E85-diff-lpython.jsonl", "HiPy": HIPY}
    if correct:
        # only the cases with CPython's result; Babelfish and PyPy from the same coverage run (E185)
        sources["Babelfish"] = os.path.join(RESULTS, "E189", "E185-diff-Babelfish.jsonl")
    if forced:
        # PyPy coverage: E185 (branch claude/graalpy-coverage c6c8f0d4f2, copied to E189/E185-diff-PyPy.jsonl)
        sources["PyPy"] = os.path.join(RESULTS, "E189", "E185-diff-PyPy.jsonl")
    covered, seconds, seen = {}, collections.defaultdict(dict), []
    for system, source in sources.items():
        results = {key(r["case"]): r for r in rows(source)}
        results = {k: r for k, r in results.items() if k[0] != "repros"}
        seen.append(set(results))
        covered[system] = {k for k, r in results.items() if r["status"] in (("ok",) if correct else ("ok", "diff"))}
        for k in covered[system]:
            runner = results[k].get("runner")
            if runner:
                seconds[system][k] = (runner["compile_ms"] + runner["jit_ms"]) / 1e3
    # E184: compile times of LPython (lpython compile), Babelfish (setup + JIT warm-up, a sample of up to 12 cases per
    # set) and HiPy (CREATE FUNCTION + first query in LingoDB), one fresh process per case
    e184 = os.path.join(RESULTS, "E184")
    for r in rows(os.path.join(e184, "lpython.jsonl")):
        if r["status"] in ("ok", "diff") and r.get("runner", {}).get("compile_ms") is not None:
            seconds["LPython"][key(r["case"])] = r["runner"]["compile_ms"] / 1e3
    for r in rows(os.path.join(e184, "babelfish.jsonl")):
        runner = r.get("runner") or {}
        if r["status"] in ("ok", "diff") and "setup_ms" in runner:
            seconds["Babelfish"][key(r["case"])] = (runner["setup_ms"] + runner["warmup_extra_ms"]) / 1e3
    for r in rows(os.path.join(e184, "hipy.jsonl")):
        if "create_ms" in r:
            seconds["HiPy"][key(r["case"])] = (r["create_ms"] + r["query_ms"]) / 1e3
    if forced:
        # E189: time to full speed with a forced early compile. Babelfish: setup + (first round - median round), Truffle
        # with BackgroundCompilation=false, SingleTierCompilationThreshold=100 (up to 4 cases per set). PyPy: setup +
        # (first pass - median pass) with --jit threshold=1,function_threshold=1,trace_eagerness=1 (the E184 sample)
        e189 = os.path.join(RESULTS, "E189")
        seconds["Babelfish"] = {}
        for name in ("synthetic-babelfish-forced.jsonl", "synthetic-babelfish-forced-topup.jsonl",
                     "synthetic-babelfish-forced-topup2.jsonl"):
            for r in rows(os.path.join(e189, name)) if os.path.exists(os.path.join(e189, name)) else []:
                runner = r.get("runner") or {}
                if r["status"] in ("ok", "diff") and "setup_ms" in runner:
                    seconds["Babelfish"][key(r["case"])] = (runner["setup_ms"] + runner["warmup_extra_ms"]) / 1e3
        for r in rows(os.path.join(e189, "synthetic-pypy-forced.jsonl")):
            if r["status"] == "ok":
                seconds["PyPy"][key(r["case"])] = (r["setup_ms"] + r["warmup_extra_ms"]) / 1e3
    universe = set.intersection(*seen)
    return universe, covered, seconds, list(sources)


OTHER = ("other",)


def chart(name, title, subtitle, universe, covered, seconds, systems, unit_note, log=False, min_set=0):
    patterns = collections.defaultdict(list)
    for udf in universe:
        patterns[tuple(s for s in systems if udf in covered[s])].append(udf)
    sets = sorted(patterns.items(), key=lambda kv: (-len(kv[0]), -len(kv[1])))
    small = [kv for kv in sets if len(kv[1]) < min_set]
    if small:
        # sets with fewer than min_set cases go into one column without dots and bars
        sets = [kv for kv in sets if len(kv[1]) >= min_set] + [(OTHER, [u for _, us in small for u in us])]
    n = len(sets)
    fig = plt.figure(figsize=(max(12.5, 1.05 * n + 3.2), 7.2), dpi=200)
    grid = fig.add_gridspec(3, 1, height_ratios=[1.5, 1.25, 2.2], hspace=0.08)
    top, mid, bottom = fig.add_subplot(grid[0]), fig.add_subplot(grid[1]), fig.add_subplot(grid[2])
    xs = range(n)

    counts = [len(u) for _, u in sets]
    top.bar(xs, counts, color="#898781", width=0.6, zorder=2)
    for x, c in zip(xs, counts):
        top.text(x, c, f"{c}", ha="center", va="bottom", fontsize=9, color=INK)
    top.set_ylabel("UDFs in the set", fontsize=9, color=MUTED)
    top.set_xlim(-0.6, n - 0.4)
    top.set_xticks([])
    top.grid(axis="y", color=GRID, zorder=0)
    for side in ("top", "right", "bottom"):
        top.spines[side].set_visible(False)
    top.tick_params(colors=MUTED, labelsize=8)

    # membership matrix
    for y, system in enumerate(systems):
        for x, (members, _) in enumerate(sets):
            inside = system in members
            mid.scatter(x, y, s=95, color=COLORS[system] if inside else OFF, zorder=3, edgecolor="white", linewidth=1.5)
        total = len(covered[system] & universe)
        mid.text(n - 0.35, y, f"{total} of {len(universe)}", va="center", fontsize=8, color=MUTED)
    for x, (members, _) in enumerate(sets):
        ys = [systems.index(s) for s in members if s in systems]
        if len(ys) > 1:
            mid.plot([x, x], [min(ys), max(ys)], color="#898781", linewidth=2, zorder=2)
    mid.set_yticks(range(len(systems)), systems)
    mid.set_ylim(len(systems) - 0.5, -0.5)
    mid.set_xlim(-0.6, n - 0.4)
    mid.set_xticks([])
    for side in ("top", "right", "bottom", "left"):
        mid.spines[side].set_visible(False)
    mid.tick_params(axis="y", length=0, labelsize=9.5, colors=INK)

    # mean compile time per system and set
    width = 0.8 / max(1, len(systems))
    ymax = 0
    for i, system in enumerate(systems):
        for x, (members, udfs) in enumerate(sets):
            if system not in members:
                continue
            values = [seconds[system][u] for u in udfs if u in seconds[system]]
            offset = (i - (len(systems) - 1) / 2) * width
            if not values:
                bottom.text(x + offset, 0.012 if log else 0.02, "n/m", rotation=90, ha="center", va="bottom", fontsize=6.5, color=MUTED)
                continue
            mean = statistics.fmean(values)
            ymax = max(ymax, mean)
            bottom.bar(x + offset, mean, width=width * 0.92, color=COLORS[system], zorder=2)
            bottom.text(x + offset, mean, f"{mean:.0f}" if mean >= 10 else f"{mean:.2g}", rotation=90, ha="center", va="bottom", fontsize=6.5, color=INK)
    if log:
        bottom.set_yscale("log")
        bottom.set_ylim(0.01, ymax * 4)
    else:
        bottom.set_ylim(0, ymax * 1.3)
    bottom.set_xlim(-0.6, n - 0.4)
    bottom.set_xticks(list(xs), [f"{len(small)} small sets" if m == OTHER else f"set {i + 1}"
                                 for i, (m, _) in zip(xs, sets)], fontsize=8, color=MUTED)
    bottom.set_ylabel("mean compile time (s)" + (", log scale" if log else ""), fontsize=9, color=MUTED)
    bottom.grid(axis="y", color=GRID, zorder=0)
    for side in ("top", "right"):
        bottom.spines[side].set_visible(False)
    bottom.tick_params(colors=MUTED, labelsize=8)
    handles = [plt.Rectangle((0, 0), 1, 1, color=COLORS[s]) for s in systems]
    bottom.legend(handles, systems, frameon=False, fontsize=8, ncol=len(systems), loc="upper center",
                  bbox_to_anchor=(0.5, -0.12))
    fig.text(0.01, 0.005, unit_note, fontsize=7.5, color=MUTED, va="bottom")

    h = fig.get_figheight()
    fig.suptitle(title, x=0.01, y=1 - 0.12 / h, ha="left", va="top", fontsize=13, fontweight="bold", color=INK)
    fig.text(0.01, 1 - 0.45 / h, subtitle, fontsize=9, color=MUTED, va="top")
    fig.subplots_adjust(left=0.17, right=0.9, top=1 - 0.9 / h, bottom=0.14)
    fig.savefig(os.path.join(HERE, f"{name}.png"), facecolor="white")
    plt.close(fig)

    print(f"== {name}")
    for i, (members, udfs) in enumerate(sets):
        parts = []
        for s in members:
            v = [seconds[s][u] for u in udfs if u in seconds[s]]
            parts.append(f"{s} mean {statistics.fmean(v):.2f} median {statistics.median(v):.2f}" if v else f"{s} n/m")
        print(f"set {i + 1}: {len(udfs)} UDFs, {'+'.join(members) or '(none)'}: " + "; ".join(parts))


chart("udfbench-coverage-sets", "UDFBench: which UDFs each system compiles, and its compile time on them",
      "25 UDFBench scalar UDFs. A set holds the UDFs that exactly the marked systems compile.",
      *udfbench(),
      "Compile time: Codon (Patched) and Numba inside NES; LPython standalone; HiPy front end + LingoDB lowering with "
      "opt/llc -O3, without a query (5 tool processes);\nBabelfish has no compile step: query setup + JIT warm-up "
      "(extra time of the first run); PyPy (default JIT): setup + extra time of the first pass.")
chart("synthetic-coverage-sets", "Synthetic test cases: which cases each system compiles, and its compile time on them",
      "222 builtin cases and 80 UDF programs. A set holds the cases that exactly the marked systems compile and run "
      "to the end (correct or not).",
      *synthetic(),
      "Compile time, one fresh process per case: Codon (Patched), Numba in the NES UDF runner; LPython compile; HiPy CREATE "
      "FUNCTION + first query in LingoDB;\nBabelfish query setup + JIT warm-up (mean of a sample of up to 12 cases per set).")
chart("synthetic-coverage-sets-forced", "Synthetic test cases: compile time, with a forced JIT compile for Babelfish and PyPy",
      "222 builtin cases and 80 UDF programs. A set holds the cases that exactly the marked systems compile and run "
      "to the end (correct or not). PyPy runs all of them.",
      *synthetic(forced=True),
      "Codon (Patched), Numba: compile in the NES UDF runner; LPython compile; HiPy CREATE FUNCTION + first query in LingoDB. "
      "Babelfish and PyPy: time to full speed with a forced early JIT compile\n(Babelfish: synchronous compile after 100 calls, "
      "up to 4 cases per set; PyPy: --jit threshold=1, about 3.4 s of it is tracing its own start-up code; up to 12 cases per set). "
      "Without forcing, the medians are Babelfish 5.5 s and PyPy 0.06 s.",
      log=True)
chart("synthetic-coverage-sets-correct", "Synthetic test cases: which cases each system gets right, and its compile time on them",
      "222 builtin cases and 80 UDF programs. A set holds the cases where exactly the marked systems give CPython's result "
      "for all rows. Sets with fewer than 5 cases are combined at the right.",
      *synthetic(forced=True, correct=True),
      "Codon (Patched), Numba: compile in the NES UDF runner; LPython compile; HiPy CREATE FUNCTION + first query in LingoDB. "
      "Babelfish and PyPy: time to full speed with a forced early JIT compile\n(Babelfish: synchronous compile after 100 calls, "
      "sample of 45 cases; PyPy: --jit threshold=1, about 3.4 s of it is tracing its own start-up code; sample of 78 cases). "
      "n/m: no case of the set in the sample.",
      log=True, min_set=5)
chart("udfbench-coverage-sets-forced", "UDFBench: compile time, with a forced JIT compile for Babelfish and PyPy",
      "25 UDFBench scalar UDFs. A set holds the UDFs that exactly the marked systems compile.",
      *udfbench(forced=True),
      "Codon (Patched) and Numba inside NES; LPython standalone; HiPy front end + LingoDB lowering with opt/llc -O3, without a "
      "query. Babelfish and PyPy: time to full speed with a forced early JIT compile\n(Babelfish: synchronous compile after "
      "100 calls, stem did not finish in 900 s and is not in the mean; PyPy: --jit threshold=1, about 4 s of it is tracing "
      "its own start-up code). Without forcing: Babelfish 7.5 s, PyPy 0.27 s (median).",
      log=True)
