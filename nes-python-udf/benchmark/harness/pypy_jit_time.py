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
"""PyPy's JIT compile time and warm-up for a UDF (E189): the counterpart of Babelfish's Truffle compile trace.

Run with PyPy, one process per UDF (a fresh JIT), optionally with --jit options (E189 forced: threshold=1,...):
    pypy3 [--jit OPTIONS] pypy_jit_time.py udfbench NAME [WARMUP_SECONDS]
    pypy3 [--jit OPTIONS] pypy_jit_time.py case MODULE_PATH ENTRY TYPES ROWS_JSONL [WARMUP_SECONDS]
udfbench: the unchanged UDFBench function on its rows (rows with a NULL argument skipped), as udfbench_numba's loop.
case: a codon_diff.py case on the rows the harness wrote (a NULL row skipped, a BYTES value decoded).
The function is called once per row in a Python loop, pass after pass: the first pass, then passes for WARMUP_SECONDS
(default 3), then 5 timed passes. A raising row costs time like any other row. Prints one JSON line:
  setup_ms (from the start of this script to the first pass: imports, UDF module, rows; the JIT can compile there
  too), first_pass_ms, median_pass_ms (of the 5 timed passes), warmup_extra_ms = first - median,
  jit_tracing_ms + jit_backend_ms = jit_compile_ms (pypyjit.get_stats_snapshot: time spent tracing and in the backend,
  in the thread that runs the UDF), loops, bridges and aborts; the same JIT numbers after the first pass (first_pass_*).
"""

import time

STARTED = time.perf_counter()  # first: setup_ms counts from here (module load, rows) to the first pass

import base64
import importlib.util
import json
import os
import platform
import sys

import pypyjit


def jit_stats():
    snapshot = pypyjit.get_stats_snapshot()
    times, counters = snapshot.counter_times, snapshot.counters
    return {"jit_tracing_ms": round(times["TRACING"] * 1000, 2), "jit_backend_ms": round(times["BACKEND"] * 1000, 2),
            "jit_compile_ms": round((times["TRACING"] + times["BACKEND"]) * 1000, 2),
            "jit_loops": counters["TOTAL_COMPILED_LOOPS"], "jit_bridges": counters["TOTAL_COMPILED_BRIDGES"],
            "jit_aborts": sum(v for k, v in counters.items() if k.startswith("ABORT_"))}


def run_pass(function, rows):
    start = time.perf_counter()
    for row in rows:
        try:
            function(*row)
        except Exception:  # noqa: BLE001, S110 - a raising row costs time like any other row
            pass
    return (time.perf_counter() - start) * 1000


def measure(function, rows, warmup):
    setup = (time.perf_counter() - STARTED) * 1000
    first = run_pass(function, rows)
    after_first = jit_stats()
    passes = 1
    started = time.perf_counter()
    while time.perf_counter() - started < warmup:
        run_pass(function, rows)
        passes += 1
    timed = sorted(run_pass(function, rows) for _ in range(5))
    median = timed[2]
    return {"rows": len(rows), "passes": passes + 5, "setup_ms": round(setup, 2), "first_pass_ms": round(first, 3), "median_pass_ms": round(median, 4),
            "warmup_extra_ms": round(max(0.0, first - median), 3), **jit_stats(),
            **{"first_pass_" + k: v for k, v in after_first.items()}}


def main():
    mode = sys.argv[1]
    if mode == "udfbench":
        name = sys.argv[2]
        warmup = float(sys.argv[3]) if len(sys.argv) > 3 else 3.0
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "udfbench_numba"))
        import udfs
        udf = udfs.function(name)

        def function(*args):
            return udf(None, *args)

        rows = [row for row in udfs.inputs(name) if all(value is not None for value in row)]
        record = {"udf": name}
    else:
        module_path, entry, types, rows_path = sys.argv[2:6]
        warmup = float(sys.argv[6]) if len(sys.argv) > 6 else 3.0
        types = types.split(",")
        for path in filter(None, os.environ.get("NES_FUZZ_IMPORT_PATHS", "").split(os.pathsep)):
            sys.path.insert(0, path)
        sys.setrecursionlimit(10000)
        spec = importlib.util.spec_from_file_location("fuzzcase", module_path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        function = getattr(module, entry)
        rows = []
        for line in open(rows_path, encoding="utf-8"):
            row = json.loads(line)
            if any(value is None for value in row):
                continue
            rows.append([(base64.b64decode(v["b64"]) if isinstance(v, dict) else v.encode("utf-8")) if kind == "BYTES" else v
                         for v, kind in zip(row, types)])
        record = {"case": module_path}
    record |= {"interpreter": platform.python_implementation(), "version": sys.version.split("\n")[0]}
    record |= measure(function, rows, warmup)
    print(json.dumps(record), flush=True)


if __name__ == "__main__":
    main()
