# /// script
# requires-python = ">=3.11"
# dependencies = ["matplotlib"]
# ///
"""E189 chart: compile time of the compilers before the first row, next to the JIT compile time and the time to full
speed of Babelfish and PyPy (default and forced early compile). One dot per UDF, the bar is the median. Log scale.

Synthetic cases: Codon (Patched) and Numba compile_ms + jit_ms of the runner (E154, E152), LPython and HiPy (E184),
Babelfish and PyPy (E189, the E184 Babelfish sample; forced Babelfish: every third case of it).
UDFBench (Babelfish default: the rerun, the first run overlapped a build on the machine): Codon (Patched) (E178) and Numba (E152-nes-numba) compile in NES, LPython (E80), Babelfish and PyPy (E189).
Babelfish time to full speed = setup (context, Python code, query) + (first round - median round). Graal compile time =
the sum of the 'opt done' times of engine.TraceCompilation (Graal's compiler threads). PyPy time to full speed = first
pass - median pass + setup (imports, UDF module, rows: with threshold=1 PyPy also traces this code, about 4 s);
PyPy JIT compile time = tracing + backend time (pypyjit), in the thread that runs the UDF.
Run: uv run chart.py
"""
import json
import os
import statistics

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.dirname(HERE)
HIPY = "/data-ssd/lukas/lingodb-hipy/harness/difftests/results-hipy-diff.jsonl"
INK, MUTED, GRID = "#0b0b0b", "#52514e", "#e1e0d9"
COLORS = {"Codon (Patched)": "#2a78d6", "Numba": "#eb6834", "LPython": "#6250d6", "HiPy": "#e87ba4",
          "Babelfish": "#1baf7a", "PyPy": "#c98a00"}
COVERED = ("ok", "diff")


def rows(path):
    path = path if os.path.isabs(path) else os.path.join(RESULTS, path)
    return [json.loads(line) for line in open(path)] if os.path.exists(path) else []


def key(case):
    group = "programs" if "/programs/" in case else "repros" if "/repros/" in case else "builtins"
    return group, os.path.basename(case)


def jit_rows(prefix, babelfish, pypy, babelfish_forced, pypy_forced):
    """The six rows of Babelfish and PyPy: lists of seconds."""
    return [
        ("Babelfish", "Graal compile time (compiler threads)", [r["truffle_compile_ms"] / 1e3 for r in babelfish if "truffle_compile_ms" in r]),
        ("Babelfish", "time to full speed", [r["full_speed_s"] for r in babelfish]),
        ("Babelfish", "time to full speed, forced compile", [r["full_speed_s"] for r in babelfish_forced]),
        ("PyPy", "JIT compile time (tracing + backend)", [r["jit_compile_ms"] / 1e3 for r in pypy]),
        ("PyPy", "time to full speed", [(r["setup_ms"] + r["warmup_extra_ms"]) / 1e3 for r in pypy]),
        ("PyPy", "time to full speed, forced compile", [(r["setup_ms"] + r["warmup_extra_ms"]) / 1e3 for r in pypy_forced]),
    ]


def synthetic():
    out = []
    for system, source in (("Codon (Patched)", "E154-diff-codon-compat.jsonl"), ("Numba", "E152-diff-numba.jsonl")):
        values = [(r["runner"]["compile_ms"] + r["runner"]["jit_ms"]) / 1e3 for r in rows(source)
                  if key(r["case"])[0] != "repros" and r["status"] in COVERED and r.get("runner")]
        out.append((system, "compile time", values))
    out.append(("LPython", "compile time", [r["runner"]["compile_ms"] / 1e3 for r in rows("E184/lpython.jsonl")
                                            if r["status"] in COVERED and (r.get("runner") or {}).get("compile_ms") is not None]))
    out.append(("HiPy", "compile time (CREATE FUNCTION + first query)",
                [(r["create_ms"] + r["query_ms"]) / 1e3 for r in rows("E184/hipy.jsonl") if "create_ms" in r]))

    def babelfish(name):
        result = []
        for r in rows(f"E189/{name}.jsonl"):
            runner = r.get("runner") or {}
            if r["status"] in COVERED and "setup_ms" in runner:
                result.append(runner | {"full_speed_s": (runner["setup_ms"] + runner["warmup_extra_ms"]) / 1e3})
        return result

    pypy = [r for r in rows("E189/synthetic-pypy.jsonl") if r["status"] == "ok"]
    pypy_forced = [r for r in rows("E189/synthetic-pypy-forced.jsonl") if r["status"] == "ok"]
    return out + jit_rows("synthetic", babelfish("synthetic-babelfish"), pypy, babelfish("synthetic-babelfish-forced"), pypy_forced)


def udfbench():
    out = [("Codon (Patched)", "compile time (in NES)", [r["compile_ms"] / 1e3 for r in rows("E178-UdfBenchCodonNumba.jsonl")]),
           ("Numba", "compile time (in NES)", [r["compile_ms"] / 1e3 for r in rows("E152-nes-numba.jsonl") if r["return_code"] == 0]),
           ("LPython", "compile time", [r["compile_ms"] / 1e3 for r in rows("E80-lpython.jsonl") if r["supported"]])]

    def babelfish(name):
        result = []
        for r in rows(f"E189/{name}.jsonl"):
            if r.get("return_code") == 0 and "setup_ms" in r:
                warmup = max(0.0, r["first_round_ns_per_row"] - r["median_ns_per_row"]) * r["rows"] / 1e9
                result.append(r | {"full_speed_s": r["setup_ms"] / 1e3 + warmup})
        return result

    pypy = [r for r in rows("E189/udfbench-pypy.jsonl") if "jit_compile_ms" in r]
    pypy_forced = [r for r in rows("E189/udfbench-pypy-forced.jsonl") if "jit_compile_ms" in r]
    return out + jit_rows("udfbench", babelfish("udfbench-babelfish-rerun" if rows("E189/udfbench-babelfish-rerun.jsonl") else "udfbench-babelfish"), pypy, babelfish("udfbench-babelfish-forced"), pypy_forced)


def panel(ax, data, title):
    data = [(s, label, v) for s, label, v in data if v]
    for y, (system, label, values) in enumerate(data):
        values = [max(v, 1e-4) for v in values]
        jitter = [((i * 0.6180339) % 1 - 0.5) * 0.42 for i in range(len(values))]
        ax.scatter(values, [y + j for j in jitter], s=13, color=COLORS[system], alpha=0.55, linewidth=0, zorder=3)
        median = statistics.median(values)
        ax.plot([median, median], [y - 0.32, y + 0.32], color=INK, linewidth=2.2, zorder=4)
        ax.text(median, y - 0.38, f"{median:.3g} s", ha="center", va="bottom", fontsize=7.5, color=INK, zorder=5)
        print(f"{title:10} {system:16} {label:42} n={len(values):3} median {median:8.3f} s  mean {statistics.mean(values):8.3f} s")
    ax.set_yticks(range(len(data)), [f"{s}: {label}  (n={len(v)})" for s, label, v in data], fontsize=8.5, color=INK)
    ax.set_ylim(len(data) - 0.4, -0.7)
    ax.set_xscale("log")
    ax.set_xlim(8e-3, 1200)
    ax.grid(axis="x", color=GRID, zorder=0)
    ax.set_title(title, loc="left", fontsize=10.5, color=INK)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.tick_params(axis="y", length=0)
    ax.tick_params(axis="x", colors=MUTED, labelsize=8)
    jit_start = next((i for i, (s, _, _) in enumerate(data) if s in ("Babelfish", "PyPy")), None)
    if jit_start:
        ax.axhline(jit_start - 0.5, color="#898781", linewidth=0.8)


def main():
    fig, (left, right) = plt.subplots(2, 1, figsize=(11, 9.6), dpi=200, gridspec_kw={"hspace": 0.32})
    panel(left, synthetic(), "Synthetic test cases")
    panel(right, udfbench(), "UDFBench scalar UDFs")
    right.set_xlabel("seconds (log scale); dot = one UDF, black bar = median", fontsize=8.5, color=MUTED)
    fig.suptitle("Compile time before the first row vs. JIT compile time and time to full speed", x=0.01, ha="left",
                 fontsize=12, color=INK)
    fig.savefig(os.path.join(HERE, "jit-compile-time.png"), bbox_inches="tight")


if __name__ == "__main__":
    main()
