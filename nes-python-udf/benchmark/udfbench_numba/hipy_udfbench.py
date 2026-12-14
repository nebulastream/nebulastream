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
"""Times the unchanged UDFBench scalar UDFs in HiPy (LingoDB), the counterpart of interpreters.py.

HiPy compiles a UDF only inside LingoDB: CREATE FUNCTION ... LANGUAGE hipy, called from a query. Per UDF, in a fresh
process (LingoDB ends the process on an SQL error):
  1. a table rows(id, a0, ...) with the UDF's rows (udfs.inputs, rows with a NULL argument skipped, as interpreters.py);
  2. CREATE FUNCTION with the UDFBench file, @hipy.compiled_function on its functions (as the difftests harness does), and
     an entry that calls the UDF with None for UDFBench's `self` and the constants of the query;
  3. check: one query over all rows, results against CPython's (the same function in this process);
  4. timing on a table `big` with the rows repeated `copies` times, so that one query over it takes about TARGET_S
     (LingoDB compiles every query, 20-30 ms; with the 15k-80k rows alone the UDF would take less than that). ROUNDS
     times each, best: `full` = SELECT f(a..) FROM big, `empty` = the same with WHERE id < 0 (the compile, nothing runs),
     `scan` = SELECT a0 FROM big and `scan_empty` its compile. ns per row = (full - empty) / rows of big: the UDF calls
     with LingoDB's scan and result column, without the query compile; scan_ns_per_row = the scan and result alone.
Runs in the lingodb-dev image (see E188/run.sh) with the hipy venv's Python.

    hipy_udfbench.py WORK_DIR OUT.jsonl [UDF ...]    driver: one child per UDF, appends one JSON line per UDF
    hipy_udfbench.py --child WORK_DIR UDF            child: prints one JSON line
"""
import ast
import json
import math
import os
import re
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import udfs  # noqa: E402

REPOSITORY = os.path.abspath(os.path.join(HERE, "../../.."))
TEST = os.path.join(REPOSITORY, "nes-systests/benchmark/UdfBenchCodonNumba.test")
SCALAR = os.path.join(REPOSITORY, "nes-systests/udf/pyudfs/StreamUDFBench/scalar")
ROUNDS = 5
TARGET_S = 1.0
LIBS = ["hipy", "hipy.lib.re", "hipy.lib.math", "hipy.lib.datetime", "hipy.lib.random", "hipy.lib.statistics",
        "hipy.lib.collections", "hipy.lib.urllib.parse"]
SQL = {"VARSIZED": "TEXT", "INT32": "BIGINT", "INT64": "BIGINT", "FLOAT64": "float8"}


def returns():
    """UDF name -> NES return type, from the INLINE CREATE FUNCTION statements of the benchmark test."""
    pattern = re.compile(r"^CREATE FUNCTION (\w+?)_(?:inline|adapted) \(.*?\) RETURNS (\w+) ", re.MULTILINE)
    return dict(pattern.findall(open(TEST).read()))


def decorate(source):
    """@hipy.compiled_function on every top-level function (difftests/prep.py)."""
    lines = source.split("\n")
    inserts = []
    for node in ast.parse(source).body:
        if isinstance(node, ast.FunctionDef):
            first = node.decorator_list[0].lineno if node.decorator_list else node.lineno
            inserts.append((first - 1, " " * node.col_offset + "@hipy.compiled_function"))
    for index, text in sorted(inserts, reverse=True):
        lines.insert(index, text)
    return "\n".join(lines)


def same(expected, got, name):
    if name == "addnoise":
        return isinstance(got, float)
    if isinstance(expected, float) and isinstance(got, float):
        return expected == got or (math.isnan(expected) and math.isnan(got)) or math.isclose(expected, got, rel_tol=1e-9)
    return expected == got


def child(work, name):
    import lingodb
    import pyarrow as pa

    source, columns, kinds = udfs.UDFS[name]
    rows = [row for row in udfs.inputs(name) if all(value is not None for value in row)]
    variable = [i for i, column in enumerate(columns) if not column.startswith("='")]
    arrow = {"str": pa.string(), "int": pa.int64(), "float": pa.float64()}
    sql = {"str": "TEXT", "int": "BIGINT", "float": "float8"}
    record = {"udf": name, "rows": len(rows)}
    db = os.path.join(work, name, "db")
    shutil.rmtree(db, ignore_errors=True)
    os.makedirs(os.path.dirname(db), exist_ok=True)
    con = lingodb.connect_to_db(db)
    table = {"id": pa.array(range(len(rows)), pa.int64())}
    for k, i in enumerate(variable):
        table[f"a{k}"] = pa.array([row[i] for row in rows], arrow[kinds[i]])
    con.sql_stmt("create table rows (id bigint not null, " +
                 ", ".join(f"a{k} {sql[kinds[i]]} not null" for k, i in enumerate(variable)) + ");")
    con.append_table("rows", pa.table(table))
    # the entry: variable arguments as parameters, constants (and frequentterms' N) as literals
    parameters = [f"a{k}" for k in range(len(variable))]
    call, k = [], 0
    for i, column in enumerate(columns):
        if column.startswith("='"):
            call.append(repr(column[2:-1]))
        else:
            call.append(f"a{k}")
            k += 1
    if name == "frequentterms":
        call.append(str(udfs.FREQUENTTERMS_N))
    module = ("\n".join(f"import {lib}" for lib in LIBS) + "\n\n" + decorate(open(os.path.join(SCALAR, f"{name}.py")).read())
              + f"\n\n\n@hipy.compiled_function\ndef ub_{name}({', '.join(parameters)}):\n"
              f"    return {name}(None, {', '.join(call)})\n")
    signature = ", ".join(f"a{k} {sql[kinds[i]]}" for k, i in enumerate(variable))
    create = f"CREATE OR REPLACE FUNCTION ub_{name}({signature}) RETURNS {SQL[returns()[name]]} AS $$\n{module}$$ LANGUAGE hipy;"
    open(os.path.join(work, name, "create.sql"), "w").write(create)
    started = time.perf_counter()
    con.sql_stmt(create)
    record["create_ms"] = round((time.perf_counter() - started) * 1000, 1)
    query = f"select ub_{name}({', '.join(parameters)}) as r from rows"
    result = con.sql(query)
    got = result.column("r").to_pylist() if hasattr(result, "column") else list(result.to_arrow().column("r").to_pylist())
    function = udfs.function(name)
    mismatches, examples = 0, []
    for row, value in zip(rows, got):
        try:
            expected = function(None, *row)
        except Exception as error:  # noqa: BLE001
            expected = f"raises {type(error).__name__}"
        if not same(expected, value, name):
            mismatches += 1
            if len(examples) < 3:
                examples.append({"input": [str(v)[:80] for v in row], "expected": str(expected)[:80], "got": str(value)[:80]})
    record |= {"results": len(got), "mismatches": mismatches, "examples": examples}
    # copies of the rows for about TARGET_S per query, from the check query's time (it includes one compile)
    started = time.perf_counter()
    con.sql(query)
    once = time.perf_counter() - started
    copies = max(1, min(200, math.ceil(TARGET_S / max(once, 1e-3))))
    count = len(rows) * copies
    con.sql_stmt("create table big (id bigint not null, " +
                 ", ".join(f"a{k} {sql[kinds[i]]} not null" for k, i in enumerate(variable)) + ");")
    for copy in range(copies):  # one append per copy, built from Python lists (one large concatenated append fails)
        part = {"id": pa.array(range(copy * len(rows), (copy + 1) * len(rows)), pa.int64())}
        for k, i in enumerate(variable):
            part[f"a{k}"] = pa.array([row[i] for row in rows], arrow[kinds[i]])
        con.append_table("big", pa.table(part))
    query = query.replace(" from rows", " from big")
    scan = "select a0 as r from big"
    times = {"full": [], "empty": [], "scan": [], "scan_empty": []}
    for _ in range(ROUNDS):
        for key, text in (("full", query), ("empty", query + " where id < 0"), ("scan", scan),
                          ("scan_empty", scan + " where id < 0")):
            started = time.perf_counter()
            con.sql(text)
            times[key].append(time.perf_counter() - started)
    best = {key: min(values) for key, values in times.items()}
    record |= {"copies": copies, "big_rows": count}
    record |= {f"{key}_ms": round(value * 1000, 2) for key, value in best.items()}
    record["ns_per_row"] = round((best["full"] - best["empty"]) / count * 1e9, 1)
    record["scan_ns_per_row"] = round((best["scan"] - best["scan_empty"]) / count * 1e9, 1)
    print(json.dumps(record), flush=True)
    shutil.rmtree(db, ignore_errors=True)
    os._exit(0)


def driver(work, out, names):
    with open(out, "a") as sink:
        for name in names or list(udfs.UDFS):
            record = {"udf": name, "compiler": "HiPy"}
            try:
                done = subprocess.run([sys.executable, os.path.abspath(__file__), "--child", work, name], capture_output=True,
                                      text=True, errors="replace", timeout=900)
                lines = [line for line in done.stdout.splitlines() if line.startswith("{")]
                record |= json.loads(lines[-1]) if lines else {"error": (done.stdout + done.stderr)[-1500:], "rc": done.returncode}
            except subprocess.TimeoutExpired:
                record["error"] = "timeout"
            sink.write(json.dumps(record) + "\n")
            sink.flush()
            print(json.dumps({k: v for k, v in record.items() if k != "examples"})[:400], flush=True)


if __name__ == "__main__":
    if sys.argv[1] == "--child":
        child(sys.argv[2], sys.argv[3])
    else:
        driver(sys.argv[1], sys.argv[2], sys.argv[3:])
