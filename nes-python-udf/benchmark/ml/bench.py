#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Time per row of the ML suite's pre/post UDFs.

For each case and stage it measures:
- codon: the port level in nes-python-udf-runner (compiled as CREATE FUNCTION ... EXECUTION INLINE compiles it), with
  PYTHON_COMPAT as in run.sh; the median of the timed rounds over the case's input rows, after a first round;
- cpython_port: the same port file in the CPython of env.sh;
- cpython_verbatim: the verbatim level (the published code with its libraries) in the CPython of env.sh;
- codon_verbatim: the verbatim level in nes-python-udf-runner, for the UDFs that Codon compiles (with --verbatim-codon;
  an error record otherwise).
CPython repeats rounds over the rows until a time budget is used up (at least 1 round after the warm-up round) and gives
the median ns per row. The number of Codon rounds comes from the first-round time in E128 (about 3 s of rounds).
Compile time and import time are reported apart, not in the per-row time.

With --codon-only, the two CPython times are left out (to compare two builds).

Usage: bench.py [--stages pre,post] [--codon-only] [--verbatim-codon] BUILD_DIR RESULTS.jsonl [CASE_DIR...]
(source env.sh first; the cases must be prepared)
"""
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "fuzz"))
import codon_diff  # noqa: E402

CPYTHON_CHILD = r'''
import importlib.util, json, statistics, sys, time
sys.path[:0] = json.loads(sys.argv[4])
started = time.perf_counter()
spec = importlib.util.spec_from_file_location("benchcase", sys.argv[1])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
import_ms = (time.perf_counter() - started) * 1e3
function = getattr(module, sys.argv[2])
rows = json.load(open(sys.argv[3]))
budget = float(sys.argv[5])
def call(row):
    try:
        function(*row)
    except Exception:  # an error row, as the runner counts it (the audio inputs have a wrong sample rate in one row)
        pass
for row in rows:  # first round: warm-up (lazy imports, caches)
    call(row)
rounds = []
spent = 0.0
while not rounds or (spent < budget and len(rounds) < 50):
    begin = time.perf_counter_ns()
    for row in rows:
        call(row)
    elapsed = time.perf_counter_ns() - begin
    rounds.append(elapsed / len(rows))
    spent += elapsed / 1e9
print(json.dumps({"import_ms": import_ms, "median_ns_per_row": statistics.median(rounds), "rounds": len(rounds)}))
'''


def rows_of(header):
    return [list(r) for r in header["inputs"]]


def cpython(path, header, budget):
    rows = [[codon_diff.input_bytes(v) if k == "BYTES" else v for v, k in zip(row, header["args"])]
            for row in rows_of(header)]
    with tempfile.TemporaryDirectory() as work:
        rows_path = os.path.join(work, "rows.json")
        with open(rows_path, "w", encoding="utf-8") as file:
            # bytes do not survive JSON: the child gets them as latin-1 text and the BYTES rows are re-encoded there.
            json.dump([[v.decode("latin-1") if isinstance(v, bytes) else v for v in row] for row in rows], file)
        child = CPYTHON_CHILD.replace("rows = json.load(open(sys.argv[3]))",
                                      "rows = [[v.encode('latin-1') if k == 'BYTES' else v for v, k in zip(r, "
                                      + repr(header["args"]) + ")] for r in json.load(open(sys.argv[3]))]")
        python = os.environ["ML_PYTHON"].split()
        completed = subprocess.run([*python, "-c", child, path, header["entry"], rows_path,
                                    json.dumps(header["import_paths"]), str(budget)],
                                   capture_output=True, text=True, timeout=1800, env=dict(os.environ, HF_HUB_OFFLINE="1"))
    if completed.returncode != 0:
        return {"error": completed.stderr[-500:]}
    return json.loads(completed.stdout.strip().splitlines()[-1])


def codon(build, path, header, rounds):
    runner = os.path.join(build, "nes-python-udf/benchmark/runner/nes-python-udf-runner")
    with tempfile.TemporaryDirectory() as work:
        module = "fc_" + re.sub(r"\W", "_", os.path.splitext(os.path.basename(path))[0])
        shutil.copy(path, os.path.join(work, module + ".py"))
        rows_tsv = os.path.join(work, "rows.tsv")
        with open(rows_tsv, "w", encoding="utf-8") as file:
            for row in rows_of(header):
                file.write("\t".join(codon_diff.format_input(v, t) for v, t in zip(row, header["args"])) + "\n")
        command = [runner, "--compiler", "Codon", "--entrypoint", f"{module}.{header['entry']}", "--import-path", work,
                   "--returns", header["returns"], "--input", rows_tsv, "--rounds", str(rounds), "--escaped", "1",
                   "--output", os.path.join(work, "out"), "--python-compat", "1", "--compile-cache", "0"]
        for import_path in header["import_paths"]:
            command += ["--import-path", import_path]
        for index, kind in enumerate(header["args"]):
            command += ["--arg", f"column:{index}:{kind}"]
        completed = subprocess.run(command, capture_output=True, text=True, timeout=1800)
    if completed.returncode not in (0, 2):
        return {"error": (completed.stderr or completed.stdout)[-500:]}
    return json.loads(completed.stdout.strip().splitlines()[-1])


def first_round_times():
    times = {}
    with open(os.path.join(HERE, "..", "results", "E128-ml-codon.jsonl"), encoding="utf-8") as file:
        for line in file:
            record = json.loads(line)
            name = os.path.basename(record["case"])
            if name.startswith("port_") and "runner" in record:
                key = (os.path.basename(os.path.dirname(record["case"])), name[len("port_"):-len(".py")])
                times[key] = record["runner"]["first_round_ns_per_row"]
    return times


FIRST_ROUND_NS = first_round_times()


def main():
    arguments = sys.argv[1:]
    stages = ("pre", "post")
    if arguments[0] == "--stages":
        stages = tuple(arguments[1].split(","))
        arguments = arguments[2:]
    codon_only = arguments[0] == "--codon-only"
    if codon_only:
        arguments = arguments[1:]
    verbatim_codon = arguments[0] == "--verbatim-codon"
    if verbatim_codon:
        arguments = arguments[1:]
    build, results = arguments[0], arguments[1]
    cases = arguments[2:] or sorted(os.path.join(HERE, "cases", c) for c in os.listdir(os.path.join(HERE, "cases")))
    with open(results, "a", encoding="utf-8") as out:
        for case in cases:
            for stage in stages:
                port = os.path.join(case, f"port_{stage}.py")
                header = codon_diff.parse_case(port)
                record = {"case": os.path.basename(os.path.normpath(case)), "stage": stage, "rows": len(header["inputs"])}
                per_round_s = FIRST_ROUND_NS.get((record["case"], stage), 1e9) * record["rows"] / 1e9
                rounds = max(3, min(50, int(3.0 / max(per_round_s, 1e-6))))
                record["codon"] = codon(build, port, header, rounds)
                verbatim = os.path.join(case, f"verbatim_{stage}.py")
                if not codon_only:
                    record["cpython_port"] = cpython(port, header, 3.0)
                    record["cpython_verbatim"] = cpython(verbatim, codon_diff.parse_case(verbatim), 3.0)
                if verbatim_codon:
                    record["codon_verbatim"] = codon(build, verbatim, codon_diff.parse_case(verbatim), rounds)
                out.write(json.dumps(record) + "\n")
                out.flush()
                print(record["case"], stage, {k: record[k].get("median_ns_per_row", record[k].get("error", "")[:80])
                                              for k in ("codon", "cpython_port", "cpython_verbatim", "codon_verbatim")
                                              if k in record}, flush=True)


if __name__ == "__main__":
    main()
