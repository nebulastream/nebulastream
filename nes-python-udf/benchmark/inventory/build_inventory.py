#!/usr/bin/env python3
"""Builds one table of every Python UDF in the NES UDF case sets, with attributes, dependencies, coverage per system,
the experiments that measured it, and duplicate groups.

Usage: build_inventory.py REPO OUT.csv   (REPO: a checkout of claude/cow-module-state)
Reads E185 (claude/graalpy-coverage) and E187/E188 (claude/peaceful-shannon-b2387e) through git show, and the HiPy
results in /data-ssd/lukas/lingodb-hipy/harness.
"""
import ast, csv, glob, hashlib, io, json, os, re, subprocess, sys
from collections import defaultdict

REPO, OUT = sys.argv[1], sys.argv[2]
HERE = os.path.dirname(os.path.abspath(__file__))
BENCH = os.path.join(REPO, "nes-python-udf/benchmark")
RES = os.path.join(BENCH, "results")
HIPY = "/data-ssd/lukas/lingodb-hipy/harness"
STDLIB = set(sys.stdlib_module_names)


def jl(path):
    return [json.loads(l) for l in open(path) if l.strip()]


def git_jl(branch, path):
    out = subprocess.run(["git", "-C", REPO, "show", f"{branch}:{path}"], capture_output=True, text=True).stdout
    return [json.loads(l) for l in out.splitlines() if l.strip()]


def stem(path):
    return os.path.splitext(os.path.basename(path))[0]


# ---------------------------------------------------------------- source analysis
_src_cache = {}


def module_info(path):
    if path in _src_cache:
        return _src_cache[path]
    try:
        src = open(path).read()
        tree = ast.parse(src)
    except Exception:
        _src_cache[path] = None
        return None
    defs, imports, imported_names = {}, {}, {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            defs[node.name] = node
        elif isinstance(node, ast.Assign):
            for t in node.targets:
                if isinstance(t, ast.Name):
                    defs.setdefault(t.id, node)
    for node in ast.walk(tree):  # also function-local imports
        if isinstance(node, ast.Import):
            for a in node.names:
                imports[(a.asname or a.name).split(".")[0]] = a.name
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            for a in node.names:
                imports[a.asname or a.name] = node.module
                imported_names[a.asname or a.name] = a.name
        elif isinstance(node, ast.ImportFrom):
            for a in node.names:
                imports[a.asname or a.name] = "." + (node.module or "")
    info = (src, tree, defs, imports, imported_names)
    _src_cache[path] = info
    return info


def names_in(node):
    out = set()
    for n in ast.walk(node):
        if isinstance(n, ast.Name):
            out.add(n.id)
        elif isinstance(n, ast.Attribute):
            b = n
            while isinstance(b, ast.Attribute):
                b = b.value
            if isinstance(b, ast.Name):
                out.add(b.id)
    return out


_visiting = set()
LOCAL_ROOTS = []


def resolve_local(mod, path):
    if mod.startswith("."):
        mod = mod.lstrip(".")
        roots = [os.path.dirname(path)]
    else:
        roots = [os.path.dirname(path)] + LOCAL_ROOTS
    rel = mod.replace(".", "/")
    for r in roots:
        for c in (os.path.join(r, rel + ".py"), os.path.join(r, rel, "__init__.py")):
            if mod and os.path.isfile(c):
                return c
    return None


def analyse(path, entry):
    """Returns (deps_stdlib, deps_third_party, deps_local, loc, hash, tokens) of entry and the module code it reaches."""
    info = module_info(path)
    if info is None:
        return "", "", "", 0, "", set()
    src, tree, defs, imports, imported_names = info
    d = defs.get(entry)
    if isinstance(d, ast.Assign) and isinstance(d.value, ast.Attribute) and isinstance(d.value.value, ast.Name) \
            and d.value.value.id in imports:
        lp = resolve_local(imports[d.value.value.id], path)
        if lp:  # re-export: entry = module.function
            r = analyse(lp, d.value.attr)
            return r[0], r[1], ";".join(filter(None, [r[2], imports[d.value.value.id]])), r[3], r[4], r[5]
    if entry and entry in defs:
        seen, todo = set(), [entry]
        while todo:
            n = todo.pop()
            if n in seen or n not in defs:
                continue
            seen.add(n)
            todo.extend(names_in(defs[n]) & set(defs))
        nodes = [defs[n] for n in sorted(seen)]
        used = set().union(*(names_in(x) for x in nodes))
    else:  # whole module
        nodes, used = tree.body, names_in(tree)
    mods = {imports[n] for n in used if n in imports}
    std, third, local = set(), set(), set()
    sub = []
    for n in used:
        if n not in imports:
            continue
        m = imports[n]
        lp = resolve_local(m, path)
        if lp:
            local.add(m)
            if (lp, n) not in _visiting:
                _visiting.add((lp, n))
                sub.append(analyse(lp, imported_names.get(n)))
        elif m.split(".")[0] in STDLIB:
            std.add(m.split(".")[0])
        elif not m.startswith("."):
            third.add(m.split(".")[0])
    for r in sub:
        std |= set(filter(None, r[0].split(";"))); third |= set(filter(None, r[1].split(";")))
        local |= set(filter(None, r[2].split(";")))
    std, third, local = sorted(std), sorted(third), sorted(local)
    loc = sum(len([l for l in ast.get_source_segment(src, x).splitlines() if l.strip() and not l.strip().startswith("#")])
              for x in nodes if ast.get_source_segment(src, x))
    norm = []
    for x in nodes:
        x = ast.parse(ast.unparse(x))  # copy
        for n in ast.walk(x):
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if n.name == entry:
                    n.name = "_entry"
                if n.body and isinstance(n.body[0], ast.Expr) and isinstance(getattr(n.body[0], "value", None), ast.Constant) \
                        and isinstance(n.body[0].value.value, str) and len(n.body) > 1:
                    n.body = n.body[1:]
        norm.append(ast.dump(x, annotate_fields=False))
    toks = set(re.findall(r"[A-Za-z_]\w*|\S", "\n".join(ast.unparse(x) for x in nodes)))
    if len(sub) == 1 and loc <= 3:  # thin wrapper: identity is the wrapped function
        return ";".join(std), ";".join(third), ";".join(local), sub[0][3], sub[0][4], sub[0][5]
    for r in sub:
        loc += r[3]
        norm.append(r[4])
    h = hashlib.sha1("\n".join(norm).encode()).hexdigest()[:10]
    return ";".join(std), ";".join(third), ";".join(local), loc, h, toks


def header(path):
    try:
        first = open(path).readline()
    except Exception:
        return {}
    m = re.match(r"# codon-fuzz: (.*)", first)
    return dict(kv.split("=", 1) for kv in m.group(1).split()) if m else {}


LOCAL_ROOTS += [os.path.join(REPO, "nes-systests/udf/pyudfs"), os.path.join(BENCH, "kaggle/udfs")]

# ---------------------------------------------------------------- statuses per system
status = defaultdict(dict)  # key -> system -> status


def put(key, system, value):
    if value is not None:
        status[key][system] = value


def case_key(case):
    return stem(case)


for f, system in [("E154-diff-codon-compat", "Codon"), ("E154-repros-codon", "Codon"), ("E154-real-udfs-codon", "Codon"),
                  ("E154-urllib-codon", "Codon"), ("E154-benchmark-codon", "Codon"), ("E152-ml-codon", "Codon"),
                  ("E152-diff-numba", "Numba"), ("E85-diff-lpython", "LPython"), ("E85-diff-babelfish", "Babelfish"),
                  ("E86-diff-pypy", "PyPy")]:
    for r in jl(os.path.join(RES, f + ".jsonl")):
        k = r["case"]
        k = os.path.relpath(k, REPO) if k.startswith("nes-") or k.startswith("/") else k
        key = ("ml:" + "/".join(k.split("/")[-2:])) if "/ml/cases/" in k else case_key(k)
        put(key, system, r.get("status"))
for system, f in [("GraalPy", "diff-GraalPy.jsonl"), ("Babelfish", "diff-Babelfish.jsonl"), ("PyPy", "diff-PyPy.jsonl")]:
    for r in git_jl("claude/graalpy-coverage", "nes-python-udf/benchmark/results/E185/" + f):
        put(case_key(r["case"]), system, r.get("status"))  # E185 is newer than E85/E86
for r in jl(os.path.join(HIPY, "difftests/results-hipy-diff.jsonl")):
    put(case_key(r["case"]), "HiPy", r.get("status"))
for r in jl(os.path.join(HIPY, "scan.jsonl")):  # E102 real UDFs
    put(case_key(r["case"]), "HiPy", r.get("status"))
for r in jl(os.path.join(HIPY, "results.jsonl")):
    put(case_key(r["case"]), "HiPy", r.get("status"))
# UDFBench
for r in jl(os.path.join(RES, "E66.jsonl")):
    put("udfbench_" + r["udf"], "Numba", "ok" if r.get("mismatches") == 0 else ("diff" if "mismatches" in r else "reject"))
for r in jl(os.path.join(RES, "E80-lpython.jsonl")):
    put("udfbench_" + r["udf"], "LPython", "ok" if r.get("supported") else "reject")
for r in jl(os.path.join(RES, "E81-babelfish.jsonl")):
    put("udfbench_" + r["udf"], "Babelfish", "ok")
for r in git_jl("claude/graalpy-coverage", "nes-python-udf/benchmark/results/E186-graalpy.jsonl"):
    put("udfbench_" + r["udf"], "GraalPy", "ok" if not r.get("error") else "reject")
for r in git_jl("claude/peaceful-shannon-b2387e", "nes-python-udf/benchmark/results/E187/interpreters.jsonl"):
    if r.get("interpreter") == "PyPy":
        put("udfbench_" + r["udf"], "PyPy", "ok" if not r.get("error") else "reject")
for r in jl(os.path.join(HIPY, "udfbench/E188.jsonl")):
    put("udfbench_" + r["udf"], "HiPy", r.get("status") or ("reject" if r.get("error") else "ok"))
# E89: all real UDFs with stdlib only run out of process in CPython
SYSTEMS = ["Codon", "Numba", "LPython", "Babelfish", "GraalPy", "PyPy", "HiPy"]

# ---------------------------------------------------------------- rows
rows = []


def add(set_, group, name, path, entry, key, perf="", compile_="", **extra):
    _visiting.clear()
    std, third, local, loc, h, toks = analyse(path, entry) if path else ("", "", "", 0, "", set())
    hd = header(path) if path else {}
    r = {"uid": f"{set_}:{name}", "set": set_, "group": group, "name": name,
         "file": os.path.relpath(path, REPO) if path and path.startswith(REPO) else (path or ""),
         "entry": entry or "", "args": hd.get("args", extra.pop("args", "")), "returns": hd.get("returns", extra.pop("returns", "")),
         "deps_stdlib": std, "deps_third_party": third, "deps_local": local, "loc": loc, "code_hash": h,
         "perf_experiments": perf, "compile_time_experiments": compile_, "_toks": toks}
    r.update(extra)
    for s in SYSTEMS:
        r[s] = status.get(key, {}).get(s, "")
    rows.append(r)


PERF = {
    "micro": ("E01–E59 transport/layout/NUMA; E09 DuckDB; E105–E108 interpreter modes; E58–E59 systests", "E60–E65"),
    "udfbench": ("E67–E83, E87, E151–E154 (Codon, Numba, LPython, Babelfish, in NES and runner); E178–E180 PyFlink; "
                 "E186 GraalPy; E187 CPython/PyPy; E188 HiPy", "E64–E69, E150, E172–E177"),
    "synthetic": ("", "E150 Codon; E184 Codon/Numba/LPython/HiPy/Babelfish; E189 Babelfish/PyPy JIT"),
    "repro": ("", ""),
    "numerics": ("E83, E87, E151–E153 (Codon only)", ""),
    "real": ("", "E150 (Codon)"),
    "ml": ("E129–E138 Codon vs CPython; E134, E140, E146–E149, E152–E153 NES INLINE vs IN_PROCESS", "E150, E172–E176"),
    "kaggle": ("E155–E171 (INLINE, OUT_OF_PROCESS, free-threaded CPython; E157 PyPy)", "E172–E177"),
    "systest": ("", ""),
}

# 1+2: micro and UDFBench (benchmark.json, plus addnoise and the plain-Python module)
bench = json.load(open(os.path.join(BENCH, "fuzz/cases/benchmark.json")))
for b in bench:
    set_ = "micro" if b["name"].startswith("micro_") else "udfbench"
    if "module" in b:
        path = os.path.join(REPO, b["module"])
    else:
        os.makedirs(os.path.join(HERE, "micro"), exist_ok=True)
        path = os.path.join(HERE, "micro", b["name"] + ".py")
        open(path, "w").write(b["source"])
    add(set_, "UDFBench scalar (25)" if set_ == "udfbench" else "PythonUdf*.test micro UDFs", b["name"], path, b["entry"],
        b["name"], *PERF[set_], args=",".join(b["args"]), returns=b["returns"],
        source="UDFBench (Foufoulas et al.)" if set_ == "udfbench" else "NES benchmark systests")
add("udfbench", "UDFBench scalar (25)", "udfbench_addnoise",
    os.path.join(REPO, "nes-systests/udf/pyudfs/StreamUDFBench/udfbench_scalar.py"), "addnoise", "udfbench_addnoise",
    *PERF["udfbench"], source="UDFBench (Foufoulas et al.)", notes="random.gauss; not in benchmark.json (random)")
pandas = os.path.join(REPO, "nes-systests/udf/pyudfs/StreamUDFBench/udfbench_pandas.py")
for fn in [n.name for n in ast.parse(open(pandas).read()).body if isinstance(n, ast.FunctionDef)]:
    add("udfbench", "UDFBench pandas variants", "udfbench_pandas_" + fn, pandas, fn, "",
        "E179–E180 (NES vs PyFlink pandas)", "", source="UDFBench, vectorised by us")

# 3: synthetic differential cases
for p in sorted(glob.glob(os.path.join(HERE, "builtins/*.py"))):
    expr = re.search(r"# expression: (.*)", open(p).read())
    add("synthetic", "builtins (222)", stem(p), p, "udf", stem(p), *PERF["synthetic"],
        notes="expression: " + (expr.group(1) if expr else ""), file_note="generated by fuzz/gen_builtins.py")
for p in sorted(glob.glob(os.path.join(BENCH, "fuzz/programs/*.py"))):
    add("synthetic", "programs (80)", stem(p), p, header(p).get("entry", "udf"), stem(p), *PERF["synthetic"])

# 4: Codon repros (45 of them are also in the differential set)
diff_cases = {stem(l.strip()) for l in open(os.path.join(BENCH, "fuzz/cases/diff-compat.cases"))}
for p in sorted(glob.glob(os.path.join(BENCH, "fuzz/repros/*.py"))):
    add("repro", "Codon bug repros" + (" (in differential set)" if stem(p) in diff_cases else ""), stem(p), p,
        header(p).get("entry", "udf"), stem(p), *PERF["repro"])

# 6: numeric kernels
kern = os.path.join(BENCH, "numerics/kernels.py")
for n in ast.parse(open(kern).read()).body:
    if isinstance(n, ast.FunctionDef):
        add("numerics", "numeric kernels", n.name, kern, n.name, "", *PERF["numerics"])

# 7: real UDFs (all 511 catalog entries; those without a case have no file)
urllib = {stem(l.strip()) for l in open(os.path.join(BENCH, "fuzz/cases/urllib.cases"))}
for c in jl(os.path.join(BENCH, "real-udfs/catalog.jsonl")):
    path = os.path.join(REPO, c["case"]) if c.get("case") else None
    entry = header(path).get("entry") if path else None
    name = stem(path) if path else c["id"]
    perf = "E101 HiPy split (cmsspark)" if name.startswith("cmsspark") else ""
    add("real", c.get("origin", ""), name, path, entry, name, perf, PERF["real"][1] if path else "",
        source=c.get("source", ""), url=c.get("url", ""), license=c.get("license", ""), kind=c.get("kind", ""),
        tags=";".join(c.get("tags", [])), python_features=";".join(c.get("python_features", [])),
        has_case="yes" if path else "no", notes=(c.get("case_skipped") or "") + ("; urllib trial" if name in urllib else ""),
        CPython_out_of_process="")
    if path:
        rows[-1]["CPython_out_of_process"] = "ok (E89)" if not rows[-1]["deps_third_party"] else "not run (third-party package)"

# 8: ML suite
for d in sorted(glob.glob(os.path.join(BENCH, "ml/cases/*/"))):
    case = os.path.basename(d.rstrip("/"))
    for level in ["port", "verbatim"]:
        for stage in ["pre", "post"]:
            p = os.path.join(d, f"{level}_{stage}.py")
            if os.path.exists(p):
                perf = PERF["ml"][0]
                if case in ("tabular_titanic", "text_minilm", "text_sst2", "vision_mobilenet") and level == "port":
                    perf += "; E181–E182 PyFlink" + ("; E183 eKuiper" if case == "tabular_titanic" else "")
                add("ml", case.split("_")[0], f"{case}/{level}_{stage}", p, header(p).get("entry", stage),
                    f"ml:{case}/{level}_{stage}.py", perf, PERF["ml"][1], level=level, stage=stage)

# 9: Kaggle NFL query
kq = set()
for q in glob.glob(os.path.join(BENCH, "kaggle/queries/**/*"), recursive=True):
    if os.path.isfile(q):
        kq |= set(re.findall(r"ENTRYPOINT '([\w.]+)'", open(q, errors="ignore").read()))
for ep in sorted(kq):
    mod, fn = ep.rsplit(".", 1)
    p = os.path.join(BENCH, "kaggle/udfs", mod + ".py")
    add("kaggle", mod, ep, p if os.path.exists(p) else None, fn, "", *PERF["kaggle"])

# 10: functional systest UDFs not in a set above
seen_eps = set()
for t in glob.glob(os.path.join(REPO, "nes-systests/**/*.test"), recursive=True):
    seen_eps |= set(re.findall(r"ENTRYPOINT '([\w.]+)'", open(t, errors="ignore").read()))
for ep in sorted(seen_eps):
    mod, fn = ep.rsplit(".", 1)
    if mod.startswith("real_udfs") or mod.startswith("StreamUDFBench"):
        continue
    p = os.path.join(REPO, "nes-systests/udf/pyudfs", mod.replace(".", "/") + ".py")
    if not os.path.exists(p):
        continue
    add("systest", mod, ep, p, fn, "", *PERF["systest"])

# ---------------------------------------------------------------- duplicates
by_hash = defaultdict(list)
for r in rows:
    if r["code_hash"] and r["set"] != "synthetic" or (r["code_hash"] and r["group"].startswith("programs")):
        by_hash[r["code_hash"]].append(r)
gid = 0
for h, rs in sorted(by_hash.items()):
    if len(rs) > 1:
        gid += 1
        for r in rs:
            r["dup_group"] = f"D{gid:03d}"
            r["duplicate_of"] = "; ".join(x["uid"] for x in rs if x is not r)
cand = [r for r in rows if r["_toks"] and r["set"] != "synthetic" or r["group"].startswith("programs")]
for i, a in enumerate(cand):
    best = []
    for b in cand:
        if b is a or b.get("code_hash") == a.get("code_hash") or b["set"] == a["set"] and b["group"] == a["group"]:
            continue
        if len(a["_toks"]) < 8 or len(b["_toks"]) < 8:
            continue
        j = len(a["_toks"] & b["_toks"]) / len(a["_toks"] | b["_toks"])
        if j >= 0.75:
            best.append((j, b["uid"]))
    a["similar_to"] = "; ".join(f"{u} ({j:.2f})" for j, u in sorted(best, reverse=True)[:3])

COLS = ["uid", "set", "group", "name", "source", "origin_url", "license", "kind", "level", "stage", "has_case", "file",
        "entry", "args", "returns", "loc", "deps_stdlib", "deps_third_party", "deps_local", "tags", "python_features",
        "Codon", "Numba", "LPython", "Babelfish", "GraalPy", "PyPy", "HiPy", "CPython_out_of_process",
        "perf_experiments", "compile_time_experiments", "code_hash", "dup_group", "duplicate_of", "similar_to",
        "label", "keep", "notes"]
with open(OUT, "w", newline="") as f:
    w = csv.DictWriter(f, COLS, extrasaction="ignore")
    w.writeheader()
    for r in rows:
        r["origin_url"] = r.get("url", "")
        w.writerow(r)
print(len(rows), "rows;", gid, "exact duplicate groups;", sum(1 for r in rows if r.get("similar_to")), "with similar code")
