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
"""Times the unchanged UDFBench scalar UDFs in a Python interpreter (CPython, PyPy), the counterpart of run.py --loop's
cpython_ns_per_row.

Run it with the interpreter to measure, one process per UDF (a fresh JIT for PyPy):
    pypy3 interpreters.py [--min-passes N] [--max-passes N] [--budget SECONDS] UDF
It loads the UDF's rows as run.py does (rows with a NULL argument are skipped: the query result is NULL for them), then
calls the function once per row in a Python loop, pass after pass. It runs at least --min-passes and at most --max-passes
passes, and stops after --budget seconds once --min-passes are done. A raising row costs time like any other row. Prints one
JSON line: the first pass and the best pass as ns per row, the number of passes and the interpreter.
"""

import json
import math
import platform
import sys
import time

import udfs


def measure(name, min_passes, max_passes, budget):
    function = udfs.function(name)
    rows = [row for row in udfs.inputs(name) if all(value is not None for value in row)]
    times = []
    started = time.perf_counter()
    while len(times) < max_passes and (len(times) < min_passes or time.perf_counter() - started < budget):
        start = time.perf_counter()
        for row in rows:
            try:
                function(None, *row)
            except Exception:  # noqa: BLE001, S110 - a raising row costs time like any other row
                pass
        times.append(time.perf_counter() - start)
    return {"udf": name, "interpreter": platform.python_implementation(), "version": sys.version.split("\n")[0],
            "rows": len(rows), "passes": len(times), "first_ns_per_row": round(times[0] / len(rows) * 1e9, 1),
            "best_ns_per_row": round(min(times) / len(rows) * 1e9, 1),
            "median_ns_per_row": round(sorted(times)[len(times) // 2] / len(rows) * 1e9, 1)}


if __name__ == "__main__":
    arguments = sys.argv[1:]

    def option(flag, default):
        if flag in arguments:
            index = arguments.index(flag)
            value = arguments[index + 1]
            del arguments[index:index + 2]
            return type(default)(value)
        return default

    min_passes = option("--min-passes", 3)
    max_passes = option("--max-passes", 20)
    budget = option("--budget", 20.0)
    for udf in arguments or list(udfs.UDFS):
        print(json.dumps(measure(udf, min_passes, max_passes, budget)), flush=True)
