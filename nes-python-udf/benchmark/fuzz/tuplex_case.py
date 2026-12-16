# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Runs a UDF through Tuplex (E199): Tuplex traces the UDF on a sample, compiles the common case with LLVM and runs the
other rows in CPython. Run with a Python that has tuplex (0.3.6, CPython 3.11), one process per UDF:

    python tuplex_case.py case MODULE_PATH ENTRY TYPES RETURNS ROWS_JSONL REFERENCE_OUT OUT_PATH
    python tuplex_case.py udfbench NAME [unchanged|stripped|rewritten]

case: a codon_diff.py case. ctx.parallelize(rows).map(entry).collect() on the rows the harness wrote. Tuplex drops a
row whose call raises and counts it in exception_counts; the results of the other rows come in input order. So this
script puts the results into the rows where the CPython reference (REFERENCE_OUT) has a value, and writes ERROR into
the rows where it has an ERROR, if the numbers agree. It writes the lines in the reference format to OUT_PATH.
udfbench: the UDFBench function (unchanged, or "stripped" of its type annotations) on its rows (rows with a NULL argument skipped); `self` is a None column.
The results are compared with CPython in this process (rows that raise in CPython are left out on both sides).
udfbench NAME rewritten (E200): the hand rewrite ../udfbench_tuplex/NAME.py, with .resolve(Exception, EXCEPT) for its
except branch, on the ASCII rows only (Tuplex fails the whole query on a non-ASCII string), repeated until there are
at least $TUPLEX_MIN_ROWS rows (default 200000). The results are compared with the ORIGINAL function in CPython.
Also the time per row of the original and of the rewrite in a CPython loop in this process (best of 3 passes, each
over the rows in order until all are done or 2 s have passed), and Tuplex's time per row: tuplex_exec_ns (fast +
slow path of its stages) and tuplex_collect_ns (collect() without Tuplex's compile time; includes the conversion of
the results to Python objects): cpython_original_ns, cpython_rewrite_ns, tuplex_exec_ns, tuplex_collect_ns.

A query that Tuplex cannot build or run (it returns its error message as the result) is an error (exit 3).
Prints one JSON line (on the original stdout; Tuplex's own log goes to $TUPLEX_CASE_LOG or a temporary file):
  context_ms (tuplex.Context), map_ms (the map() call: Tuplex traces the sample and types the UDF here),
  collect_ms (compile + execution), compile_ms = map_ms + Tuplex's total_compilation_time_s (logical optimization,
  LLVM optimization, LLVM compilation), fallback (Tuplex logged "using fallback" or "could not parse provided code":
  the UDF runs in CPython, not compiled),
  errors (Tuplex [error] log lines), fast/slow path times, exception_counts.
"""

import time

STARTED = time.perf_counter()

import base64
import importlib.util
import json
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
LOG_PATH = None


def redirect_log():
    """Tuplex logs from C++ to fd 1 and 2: send them to a file and keep the original stdout for the JSON line."""
    saved = os.dup(1)
    path = os.environ.get("TUPLEX_CASE_LOG")
    log = open(path, "w") if path else tempfile.NamedTemporaryFile("w+", prefix="tuplex-", suffix=".log", delete=False)
    os.dup2(log.fileno(), 1)
    os.dup2(log.fileno(), 2)
    return saved, log.name


def log_facts(path):
    text = open(path, encoding="utf-8", errors="replace").read()
    lines = text.splitlines()
    # Tuplex runs the UDF in CPython (pickled) if it cannot parse or type it
    return {"fallback": any("using fallback" in line or "could not parse provided code" in line for line in lines),
            "errors": [line.split("] ", 3)[-1][:200] for line in lines if "[error]" in line][:5],
            "warnings": [line.split("] ", 3)[-1][:200] for line in lines if "[warning]" in line and "JIT compiler" not in line][:5]}


def run(rows, function, resolver=None):
    import tuplex
    started = time.perf_counter()
    context = tuplex.Context(conf={"executorCount": 0, "driverMemory": "1G", "webui.enable": False})
    context_ms = (time.perf_counter() - started) * 1000
    started = time.perf_counter()
    dataset = context.parallelize(rows).map(function)
    if resolver is not None:
        dataset = dataset.resolve(Exception, resolver)
    map_ms = (time.perf_counter() - started) * 1000
    started = time.perf_counter()
    out = dataset.collect()
    collect_ms = (time.perf_counter() - started) * 1000
    metrics = context.metrics.as_dict()
    stages = metrics.get("stages") or [{}]
    stats = {"context_ms": round(context_ms, 1), "map_ms": round(map_ms, 1), "collect_ms": round(collect_ms, 1),
             "compile_ms": round(map_ms + metrics.get("total_compilation_time_s", 0) * 1000, 1),
             "tuplex_compile_ms": round(metrics.get("total_compilation_time_s", 0) * 1000, 1),
             "llvm_opt_ms": round(metrics.get("llvm_optimization_time_s", 0) * 1000, 1),
             "llvm_compile_ms": round(metrics.get("llvm_compilation_time_s", 0) * 1000, 1),
             "fast_path_ms": round(sum(s.get("fast_path_time_s", 0) for s in stages) * 1000, 3),
             "slow_path_ms": round(sum(s.get("slow_path_time_s", 0) for s in stages) * 1000, 3),
             "exception_counts": dataset.exception_counts or {}}
    return out, stats


def load_module(path):
    for directory in filter(None, os.environ.get("NES_FUZZ_IMPORT_PATHS", "").split(os.pathsep)):
        sys.path.insert(0, directory)
    sys.setrecursionlimit(10000)
    # Tuplex reads the source of the UDF (dill), so the module must come from its file.
    spec = importlib.util.spec_from_file_location("fuzzcase", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["fuzzcase"] = module
    spec.loader.exec_module(module)
    return module


def case(module_path, entry, types, returns, rows_path, reference_out, out_path):
    sys.path.insert(0, HERE)
    import codon_diff
    types = types.split(",")
    function = getattr(load_module(module_path), entry)
    rows, nulls = [], []
    for line in open(rows_path, encoding="utf-8"):
        row = json.loads(line)
        nulls.append(any(value is None for value in row))
        if not nulls[-1]:
            rows.append(tuple((base64.b64decode(v["b64"]) if isinstance(v, dict) else v.encode("utf-8")) if kind == "BYTES"
                              else v for v, kind in zip(row, types)))
    reference = open(reference_out, encoding="utf-8").read().split("\n")[:len(nulls)]
    out, stats = run(rows, function)
    errors = sum(1 for line, null in zip(reference, nulls) if not null and line.startswith(("ERROR", "TIMEOUT")))
    raised = sum(stats["exception_counts"].values())
    stats["aligned"] = len(out) + raised == len(rows) and raised == errors
    sys.stdout.flush()
    failed = log_facts(LOG_PATH)["errors"]
    if failed and len(out) + raised != len(rows):
        # Tuplex returns its error message as the result list when it cannot build or run the query
        raise RuntimeError("tuplex: " + failed[0])
    results = iter(out)
    with open(out_path, "w", encoding="utf-8") as file:
        for line, null in zip(reference, nulls):
            if null:
                file.write("\\N\n")
            elif line.startswith(("ERROR", "TIMEOUT")) and stats["aligned"]:
                file.write("ERROR tuplex exception row\n")
            else:
                value = next(results, None)
                try:
                    text = "ERROR tuplex: no result" if value is None and len(out) < len(rows) - raised else \
                        codon_diff.format_result(value, returns)
                except Exception as error:  # noqa: BLE001 - a result of a type the reference cannot format
                    text = "BADTYPE " + type(error).__name__
                file.write(text + "\n")
    stats["results"] = len(out)
    return {"case": module_path}, stats


def strip_annotations(function):
    """The function without type annotations: Tuplex 0.3.6 does not parse them ("no support for error annotations").
    Written to a file and imported, because Tuplex reads the source of the UDF."""
    import ast
    import inspect
    path = inspect.getsourcefile(function)
    tree = ast.parse(open(path, encoding="utf-8").read())
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            node.returns = None
            for argument in node.args.args + node.args.kwonlyargs + node.args.posonlyargs:
                argument.annotation = None
            for argument in (node.args.vararg, node.args.kwarg):
                if argument is not None:
                    argument.annotation = None
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            node.__class__, node.targets = ast.Assign, [node.target]
    directory = tempfile.mkdtemp(prefix="tuplex-strip-")
    stripped = os.path.join(directory, os.path.basename(path))
    with open(stripped, "w", encoding="utf-8") as file:
        file.write(ast.unparse(ast.fix_missing_locations(tree)) + "\n")
    spec = importlib.util.spec_from_file_location("stripped_" + function.__name__, stripped)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return getattr(module, function.__name__)


def load_rewrite(name):
    """The Tuplex rewrite of a UDFBench UDF and its resolver (the except branch), from ../udfbench_tuplex."""
    spec = importlib.util.spec_from_file_location("tuplex_" + name, os.path.join(HERE, "..", "udfbench_tuplex", name + ".py"))
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return getattr(module, name), module.EXCEPT


def cpython_ns(function, rows, resolver=None, budget_ns=2_000_000_000):
    """Best of 3 passes, ns per row. A pass calls the function on the rows in order, until all are done or the budget
    has passed (checked every 64 rows). A row that raises takes the resolver (or is skipped, as Tuplex does)."""
    best = None
    for _ in range(3):
        started = time.perf_counter_ns()
        count = 0
        for row in rows:
            try:
                function(*row)
            except Exception:  # noqa: BLE001 - the except branch, as in Tuplex
                if resolver is not None:
                    resolver(*row)
            count += 1
            if count % 64 == 0 and time.perf_counter_ns() - started > budget_ns:
                break
        per_row = (time.perf_counter_ns() - started) / count
        best = per_row if best is None else min(best, per_row)
    return round(best, 1)


def is_ascii(value):
    return not isinstance(value, str) or (value.isascii() and "\x00" not in value)


def udfbench(name, variant="unchanged"):
    sys.path.insert(0, os.path.join(HERE, "..", "udfbench_numba"))
    import udfs
    udf = udfs.function(name)
    original, resolver = udf, None
    if variant == "stripped":
        udf = strip_annotations(udf)
    rows = [(None, *row) for row in udfs.inputs(name) if all(value is not None for value in row)]
    extra = {}
    if variant == "rewritten":
        udf, resolver = load_rewrite(name)
        ascii_rows = [row for row in rows if all(is_ascii(value) for value in row)]
        extra["rows_non_ascii_left_out"] = len(rows) - len(ascii_rows)
        rows = ascii_rows * -(-int(os.environ.get("TUPLEX_MIN_ROWS", "200000")) // len(ascii_rows))
    expected = []
    for row in rows:
        try:
            expected.append(original(*row) if variant == "rewritten" else udf(*row))
        except Exception:  # noqa: BLE001 - Tuplex drops such a row too
            pass
    if variant == "rewritten":
        extra["cpython_original_ns"] = cpython_ns(original, rows)
        extra["cpython_rewrite_ns"] = cpython_ns(udf, rows, resolver)
    out, stats = run(rows, udf, resolver)
    stats |= extra
    if variant == "rewritten":
        stats["tuplex_exec_ns"] = round((stats["fast_path_ms"] + stats["slow_path_ms"]) * 1e6 / len(rows), 1)
        stats["tuplex_collect_ns"] = round((stats["collect_ms"] - stats["tuplex_compile_ms"]) * 1e6 / len(rows), 1)
    stats["rows"] = len(rows)
    stats["results"] = len(out)
    stats["equal"] = out == expected
    if not stats["equal"]:
        stats["first_difference"] = next(([i, repr(a)[:120], repr(b)[:120]] for i, (a, b) in enumerate(zip(out, expected))
                                          if a != b), [min(len(out), len(expected)), len(out), len(expected)])
    return {"udf": name, "variant": variant}, stats


def main():
    global LOG_PATH
    saved, log_path = redirect_log()
    LOG_PATH = log_path
    try:
        record, stats = case(*sys.argv[2:9]) if sys.argv[1] == "case" else udfbench(*sys.argv[2:4])
        record |= stats
    except Exception as error:  # noqa: BLE001 - reported as a reject by the caller
        record = {"case": sys.argv[3]} if sys.argv[1] == "case" else \
            {"udf": sys.argv[2], "variant": sys.argv[3] if len(sys.argv) > 3 else "unchanged"}
        record["error"] = f"{type(error).__name__}: {str(error)[:300]}"
    sys.stdout.flush()
    record |= log_facts(log_path)
    record["process_ms"] = round((time.perf_counter() - STARTED) * 1000, 1)
    if not os.environ.get("TUPLEX_CASE_LOG"):
        os.unlink(log_path)
    os.write(saved, (json.dumps(record) + "\n").encode())
    os._exit(0 if "error" not in record else 3)


if __name__ == "__main__":
    main()
