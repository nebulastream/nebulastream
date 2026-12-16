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
"""Runs the UDFBench scalar UDFs in plain GraalPy (no Babelfish), as run.py runs them in Babelfish, to separate the cost of
GraalPy from the cost of Babelfish's engine.

Plain GraalPy: fuzz/graalpy/GraalPyMain.java, a GraalPy polyglot context with the jars of Babelfish's class path (the same
GraalPy 25.5.5 and Truffle runtime as Babelfish). One JVM per UDF, as run.py. The child loads the argument tuples without
NULL (as Babelfish loads only those rows), calls the unchanged function in a Python loop and keeps the results in a list:
round 0 writes them, then it runs rounds until WARMUP_SECONDS have passed (at most 30), then ROUNDS timed rounds; the
same schedule as Babelfish's UdfBenchRunner. --python runs the child in another interpreter (CPython) instead.
The parent compares the results with CPython (as run.py does) and appends one JSON line per UDF to
results/<experiment>.jsonl.

Usage: graalpy_bench.py --experiment E185-graalpy --babelfish DIR --java GRAALVM/bin/java --scratch DIR [--python PYTHON]
"""

import argparse
import json
import os
import pathlib
import subprocess
import sys
import time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "udfbench_numba"))

import udfs  # noqa: E402


def child(name, output, rounds, warmup_seconds):
    started = time.perf_counter_ns()
    all_rows = udfs.inputs(name)
    rows = [row for row in all_rows if not any(value is None for value in row)]
    function = udfs.function(name)
    load_ms = (time.perf_counter_ns() - started) / 1e6
    results = [None] * len(rows)

    def run():
        for index, row in enumerate(rows):
            results[index] = function(None, *row)

    started = time.perf_counter_ns()
    run()
    first = time.perf_counter_ns() - started
    with open(output, "w", encoding="utf-8", errors="surrogateescape") as file:
        for result in results:
            file.write(("NULL" if result is None else str(result)) + "\n")
    warmup_rounds = 0
    warmup_started = time.perf_counter_ns()
    while warmup_rounds < 30 and (time.perf_counter_ns() - warmup_started) / 1e9 < warmup_seconds:
        run()
        warmup_rounds += 1
    seconds = []
    for _ in range(rounds):
        started = time.perf_counter_ns()
        run()
        seconds.append((time.perf_counter_ns() - started) / 1e9)
    seconds.sort()
    per_row = 1e9 / len(rows)
    print(json.dumps({"udf": name, "rows": len(rows), "all_rows": len(all_rows), "load_ms": round(load_ms, 1),
                      "warmup_rounds": warmup_rounds, "rounds": rounds, "first_round_ns_per_row": round(first / len(rows), 1),
                      "best_ns_per_row": round(seconds[0] * per_row, 1), "median_ns_per_row": round(seconds[rounds // 2] * per_row, 1),
                      "best_ns_per_all_rows": round(seconds[0] * 1e9 / len(all_rows), 1),
                      "implementation": sys.implementation.name, "version": sys.version.split()[0]}), flush=True)


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--child":
        child(sys.argv[2], sys.argv[3], int(sys.argv[4]), float(sys.argv[5]))
        return
    # run.py of this folder (git, reference, same, RANDOM); udfbench_numba has a run.py too, so load it by path
    import importlib.util
    spec = importlib.util.spec_from_file_location("babelfish_run", HERE / "run.py")
    run = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(run)

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--experiment", required=True)
    parser.add_argument("--babelfish", required=True, help="the Babelfish checkout: its class path gives the GraalPy jars")
    parser.add_argument("--java", required=True, help="java of the GraalVM 25 JDK")
    parser.add_argument("--python", help="run the child in this interpreter instead of plain GraalPy")
    parser.add_argument("--udfs", help="comma-separated UDF names (default: all)")
    parser.add_argument("--rounds", type=int, default=3, help="timed rounds after the warm-up")
    parser.add_argument("--warmup-seconds", type=float, default=20)
    parser.add_argument("--timeout", type=float, default=900, help="seconds per UDF")
    parser.add_argument("--scratch", required=True, help="directory for the results of round 0")
    parser.add_argument("--cpus", help="taskset CPU list for the child")
    arguments = parser.parse_args()
    babelfish = pathlib.Path(arguments.babelfish)
    for directory in (run.REPOSITORY, babelfish):
        if run.git(directory, "status", "--porcelain", "--untracked-files=no"):
            raise SystemExit(f"There are uncommitted changes in {directory}. Commit them first.")
    commit, babelfish_commit = run.git(run.REPOSITORY, "rev-parse", "HEAD"), run.git(babelfish, "rev-parse", "HEAD")
    if arguments.python:
        target, version = "CPython", subprocess.run([arguments.python, "--version"], capture_output=True, text=True).stdout.strip()
        prefix = [arguments.python]
    else:
        target = "GraalPy"
        version = subprocess.run([arguments.java, "-version"], capture_output=True, text=True).stderr.splitlines()[1]
        classpath = ":".join(line for line in (babelfish / "benchmark/target/classpath.txt").read_text().split(":") if line.endswith(".jar"))
        prefix = [arguments.java, "--sun-misc-unsafe-memory-access=allow", "--enable-native-access=ALL-UNNAMED", "-cp", classpath,
                  str(HERE.parent / "fuzz/graalpy/GraalPyMain.java")]
    if arguments.cpus:
        prefix = ["taskset", "-c", arguments.cpus, *prefix]
    scratch = pathlib.Path(arguments.scratch)
    scratch.mkdir(parents=True, exist_ok=True)
    results = HERE.parent / "results" / (arguments.experiment + ".jsonl")
    names = arguments.udfs.split(",") if arguments.udfs else sorted(udfs.UDFS)
    for name in names:
        output = scratch / f"{name}.out"
        command = [*prefix, str(pathlib.Path(__file__).resolve()), "--child", name, str(output), str(arguments.rounds),
                   str(arguments.warmup_seconds)]
        started = time.monotonic()
        try:
            completed = subprocess.run(command, capture_output=True, text=True, timeout=arguments.timeout,
                                       env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
            return_code, stdout, stderr = completed.returncode, completed.stdout, completed.stderr
        except subprocess.TimeoutExpired as expired:
            return_code, stdout, stderr = "timeout", expired.stdout or "", expired.stderr or ""
            stdout = stdout.decode() if isinstance(stdout, bytes) else stdout
            stderr = stderr.decode() if isinstance(stderr, bytes) else stderr
        lines = [line for line in stdout.splitlines() if line.startswith('{"udf"')]
        record = {"experiment": arguments.experiment, "commit": commit, "babelfish_commit": babelfish_commit, "udf": name,
                  "source": udfs.UDFS[name][0], "compiler": target, "runtime": version, "cpus": arguments.cpus,
                  "return_code": return_code, "wall_s": round(time.monotonic() - started, 1), "command": command}
        if lines:
            record |= json.loads(lines[-1])
        else:
            record["error"] = (stdout + stderr)[-1500:]
        if lines and name not in run.RANDOM:
            expected = run.reference(name)
            actual = output.read_text(encoding="utf-8", errors="surrogateescape").split("\n")[:-1]
            differing = [i for i, (e, a) in enumerate(zip(expected, actual)) if not run.same(e, a)]
            record["same_results_as"] = {"CPython": len(expected) == len(actual) and not differing}
            record["differing_rows"] = len(differing) + abs(len(expected) - len(actual))
            record["differing_examples"] = [{"row": i, "cpython": expected[i][:200], "target": actual[i][:200]} for i in differing[:3]]
        with open(results, "a") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")
        best = record.get("best_ns_per_row")
        print(f"{name:18} {'best %10.1f ns/row' % best if best else 'rc %s' % return_code:24} "
              f"same as CPython: {record.get('same_results_as', {}).get('CPython', '-')} ({record.get('differing_rows', '-')} rows differ) "
              f"{record.get('error', '')[-150:]}", flush=True)


if __name__ == "__main__":
    main()
