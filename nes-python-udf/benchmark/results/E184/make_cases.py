"""Case lists of E184: the synthetic differential cases that LPython, HiPy and Babelfish compile (status ok or diff in
E85 and the HiPy difftest), for their compile times. Babelfish compiles all 302 cases; it takes up to 12 per coverage set
(every k-th case in name order), so that its run stays short.
Usage: python3 make_cases.py BUILTINS_DIR   (writes lpython.cases, babelfish.cases, hipy.ids next to this file)"""
import collections
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.dirname(HERE)
FUZZ = os.path.join(os.path.dirname(RESULTS), "fuzz")
HIPY = "/data-ssd/lukas/lingodb-hipy/harness/difftests/results-hipy-diff.jsonl"
SOURCES = {"Codon (Patched)": "E154-diff-codon-compat.jsonl", "Numba": "E152-diff-numba.jsonl",
           "Babelfish": "E85-diff-babelfish.jsonl", "LPython": "E85-diff-lpython.jsonl", "HiPy": HIPY}


def key(case):
    group = "programs" if "/programs/" in case else "repros" if "/repros/" in case else "builtins"
    return group, os.path.basename(case)


covered = {}
for system, source in SOURCES.items():
    path = source if os.path.isabs(source) else os.path.join(RESULTS, source)
    covered[system] = {key(r["case"]) for r in map(json.loads, open(path)) if r["status"] in ("ok", "diff")}
builtins = sys.argv[1]


def path_of(k):
    return os.path.join(builtins, k[1]) if k[0] == "builtins" else os.path.join(FUZZ, "programs", k[1])


universe = {k for k in covered["Babelfish"] | covered["Codon (Patched)"] if k[0] != "repros"}
sets = collections.defaultdict(list)
for k in sorted(universe):
    sets[tuple(s for s in SOURCES if k in covered[s])].append(k)
sample = []
for members, cases in sets.items():
    step = max(1, -(-len(cases) // 12))
    sample += cases[::step][:12]
open(os.path.join(HERE, "lpython.cases"), "w").write("".join(path_of(k) + "\n" for k in sorted(covered["LPython"]) if k[0] != "repros"))
open(os.path.join(HERE, "babelfish.cases"), "w").write("".join(path_of(k) + "\n" for k in sorted(sample) if k in covered["Babelfish"]))
open(os.path.join(HERE, "hipy.ids"), "w").write("".join(os.path.splitext(k[1])[0] + "\n" for k in sorted(covered["HiPy"])))
for name in ("lpython.cases", "babelfish.cases", "hipy.ids"):
    print(name, sum(1 for _ in open(os.path.join(HERE, name))))
