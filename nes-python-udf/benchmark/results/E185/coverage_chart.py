# /// script
# requires-python = ">=3.11"
# dependencies = ["matplotlib", "numpy"]
# ///
"""E185: the share of the 302 differential cases (222 builtins, 80 programs; E85 without the Codon repros) equal to
CPython, by Python feature area, with plain GraalPy next to Babelfish. Chart 8 of report-charts/coverage_breakdown.py
(hungry-margulis worktree, not in git) with the columns GraalPy and PyPy added; Babelfish, GraalPy and PyPy (7.3.20, run_pypy.sh) from E185, the others as there.

Run: uv run coverage_chart.py
"""
import ast
import collections
import json
import os
import re

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

OUT = os.path.dirname(os.path.abspath(__file__))
BENCH = os.path.abspath(os.path.join(OUT, "..", ".."))
TARGETS = ["graalpy", "babelfish", "pypy", "codon111", "codon", "numba", "lpython"]
NAMES = {"graalpy": "GraalPy", "pypy": "PyPy", "babelfish": "Babelfish", "codon111": "Codon (Patched)", "codon": "Codon", "numba": "Numba",
         "hipy": "HiPy", "lpython": "LPython"}
INK, MUTED, GRID = "#0b0b0b", "#52514e", "#e1e0d9"

# --- feature area of each builtin case, from the section comments of gen_builtins.py
SECTION_AREA = {"case mappings and predicates": "str methods", "stripping and splitting": "str methods",
                "searching": "str methods", "building strings": "str methods", "indexing and slicing": "str methods",
                "parsing": "str to number parsing", "formatting": "string formatting", "integers": "int/float arithmetic",
                "floats": "int/float arithmetic", "math": "math module", "re (Codon plugin)": "re module",
                "containers": "containers"}


def builtin_areas():
    src = open(os.path.join(BENCH, "fuzz/gen_builtins.py")).read()
    body = src[src.index("TEMPLATES = [") + len("TEMPLATES = ["):src.index("\n]\n", src.index("TEMPLATES = ["))]
    J = '"\\x1e".join'
    areas, section, chunk = [], None, []

    def flush():
        if section is None or not "".join(chunk).strip():
            return
        items = eval("[" + "".join(chunk) + "]", {"J": J})
        areas.extend([SECTION_AREA[section]] * len(items))

    for line in body.splitlines(keepends=True):
        m = re.match(r"\s*# (.+)$", line)
        if m:
            flush()
            section, chunk = m.group(1).strip(), []
        else:
            chunk.append(line)
    flush()
    return areas


BUILTIN_AREA = builtin_areas()


def program_area(name):
    n = name.lower()
    if name.startswith("min_"):
        return "Codon bug repros (by design)"
    if "json" in n:
        return "json module"
    if re.search(r"(^|_)re_|re_", n) and not n.startswith("num_"):
        return "re module"
    if any(k in n for k in ("format", "fstring", "percent_fmt", "float_fmt")):
        return "string formatting"
    if any(k in n for k in ("exc", "finally", "raise")):
        return "exceptions"
    if any(k in n for k in ("gen", "closure", "class", "recursion", "module_state", "late_binding", "lambda")):
        return "functions, classes, generators"
    if any(k in n for k in ("dict", "list", "set_ops", "tuple", "slice", "sort", "keys", "contain")):
        return "containers"
    if n.startswith("num_"):
        return "int/float arithmetic"
    return "str methods"


def area(case):
    base = case.split("/")[-1][:-3]
    m = re.match(r"b(\d{3})_", base)
    if m:
        return BUILTIN_AREA[int(m.group(1))]
    return program_area(base)


OUTCOME = {"ok": "equal to CPython", "diff": "different result", "reject": "does not compile",
           "crash": "crash or hang", "timeout": "crash or hang"}


def reason(target, rec):
    d = re.sub(r"\x1b\[[0-9;]*m", "", rec.get("detail", ""))
    if target == "hipy":
        rc = rec.get("reason_class") or ""
        if rc.startswith("library function missing"):
            return "math/re/json function missing"
        if rc.startswith("missing") and "method" in rc:
            return "str/int/float method missing"
        if rc.startswith("unsupported syntax"):
            return "syntax not supported (try, comprehensions, ...)"
        if rc.startswith(("unsupported builtin", "builtin variant", "unsupported format")):
            return "builtin argument or format form missing"
        if "py_interp" in rc:
            return "needs CPython (no native code)"
        if "MLIR" in rc:
            return "missing MLIR lowering"
        return "other"
    if target.startswith("codon"):
        if re.search(r"unsupported external functions (seq_str_str)", d):
            return "string padding/alignment not in NES runtime"
        if "unsupported external functions" in d:
            return "math function not in NES runtime"
        if re.search(r"Could not parse Python UDF: synt|syntax error", d):
            return "syntax not supported"
        if re.search(r"has no attribute|is not defined|cannot import name|missing \d+ required", d):
            return "method or function missing"
        if re.search(r"does not match expected type|no function '[^']+' with arguments", d):
            return "type mismatch (int/float, bool index)"
        if target == "codon":
            # E85 kept only the end of Codon's message. Take the cause from E111 if the case still fails there.
            later = E111_REASON.get(rec["case"].split("/")[-1])
            return later if later else "type check error, fixed in Codon (Patched)"
        return "other type check error"
    if target == "numba":
        if "FORMAT_WITH_SPEC" in d or "CONVERT_VALUE" in d:
            return "f-string format spec / conversion"
        if "UnsupportedBytecodeError" in d:
            return "unsupported bytecode (global, except as e)"
        if "unsupported external symbols" in d:
            return "math function not in runtime"
        if "re flag" in d or "lookaround" in d or "re_ext" in d:
            return "re feature not supported"
        if "nopython_type_inference" in d:
            return "type inference failed (unsupported op)"
        return "other"
    if target == "lpython":
        if "Could not find the module" in d or "not found in the module" in d:
            return "module missing (re, json, math...)"
        if "not declared" in d or "does not have a type" in d or "Variable" in d and "declared" in d:
            return "needs type annotations"
        if "String method not implemented" in d or "takes no arguments" in d or "takes one argument" in d:
            return "str method missing"
        if "Internal Compiler Error" in d or "asr_to_llvm" in d or "LCompilersException" in d:
            return "internal compiler error"
        if re.search(r"Type [Mm]ismatch|types must be compatible|Arguments do not match|Conversion of|"
                     r"Assigning integer|required type is", d):
            return "type mismatch (int sizes, int/float)"
        return "other"
    return "other"


def load(target):
    if target == "hipy":
        # LingoDB with HiPy, no fallback, same 302 cases and inputs (subagent run, 2026-11-24).
        return [json.loads(l) for l in open("/data-ssd/lukas/lingodb-hipy/harness/difftests/results-hipy-diff.jsonl")]
    if target == "codon111":
        # The same 333 cases as E85, with today's Codon fork (E111 has 14 more repros, left out here).
        e85 = {r["case"].split("/")[-1] for r in load("codon")}
        recs = [json.loads(l) for l in open(os.path.join(BENCH, "results/E111-diff-codon-compat.jsonl"))]
        return [r for r in recs if r["case"].split("/")[-1] in e85]
    if target in ("graalpy", "babelfish", "pypy"):
        # E185: both at one commit; the same 302 case files as E85 (by name), plus 45 newer cases left out here
        e85 = {r["case"].split("/")[-1] for r in load("codon")}
        file = {"graalpy": "GraalPy", "babelfish": "Babelfish", "pypy": "PyPy"}[target]
        recs = [json.loads(l) for l in open(os.path.join(OUT, f"diff-{file}.jsonl"))]
        return [r for r in recs if r["case"].split("/")[-1] in e85]
    recs = [json.loads(l) for l in open(os.path.join(BENCH, f"results/E85-diff-{target}.jsonl"))]
    # The Codon bug repros fail in Codon by construction; they are left out of all charts.
    return [r for r in recs if "/repros/" not in r["case"]]


data = {t: load(t) for t in TARGETS}
assert all(len(v) == 302 for v in data.values()), {t: len(v) for t, v in data.items()}

# ---------- chart 8: share equal to CPython per feature area (heatmap)
area_order = ["str methods", "str to number parsing", "string formatting", "int/float arithmetic", "math module",
              "re module", "json module", "containers", "exceptions", "functions, classes, generators"]
counts = {a: collections.Counter() for a in area_order}
equal = {a: collections.Counter() for a in area_order}
for t in TARGETS:
    for r in data[t]:
        a = area(r["case"])
        counts[a][t] += 1
        equal[a][t] += r["status"] == "ok"
areas = [a for a in area_order if counts[a][TARGETS[0]]]
mat = np.array([[equal[a][t] / counts[a][t] for t in TARGETS] for a in areas])
fig, ax = plt.subplots(figsize=(12.5, 0.5 * len(areas) + 1.6), dpi=200)
im = ax.imshow(mat, cmap="Blues", vmin=0, vmax=1, aspect="auto")
for i, a in enumerate(areas):
    for j, t in enumerate(TARGETS):
        v = mat[i, j]
        ax.text(j, i, f"{equal[a][t]}/{counts[a][t]}", ha="center", va="center", fontsize=8,
                color="white" if v > 0.55 else INK)
ax.set_xticks(range(len(TARGETS)), [NAMES[t] for t in TARGETS], fontsize=10)
ax.xaxis.tick_top()
ax.set_yticks(range(len(areas)), areas, fontsize=10)
ax.tick_params(length=0)
for s in ax.spines.values():
    s.set_visible(False)
cb = fig.colorbar(im, ax=ax, fraction=0.03, pad=0.02)
cb.set_label("share equal to CPython", fontsize=8, color=MUTED)
cb.ax.tick_params(labelsize=7)
fig.suptitle("Test cases equal to CPython, by Python feature area", x=0.01, ha="left", fontsize=13,
             fontweight="bold")
fig.tight_layout()
for ext in ("png", "svg"):
    fig.savefig(os.path.join(OUT, f"coverage_by_feature_area.{ext}"), facecolor="white")
plt.close(fig)


for a in areas:
    print(f"{a:32s}", {t: f"{equal[a][t]}/{counts[a][t]}" for t in TARGETS})
print("total", {t: f"{sum(r['status'] == 'ok' for r in data[t])}/{len(data[t])}" for t in TARGETS})
