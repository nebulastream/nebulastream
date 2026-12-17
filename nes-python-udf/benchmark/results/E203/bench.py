"""E203: one Tuplex benchmark UDF of the real-UDF corpus in Codon (nes-python-udf-runner) and in CPython, on the rows of E201.

Usage: bench.py CASE.py RUNNER WORK

The case inputs (ASCII rows without NULL, as in E201) are repeated to at least 200,000 rows. CPython calls the case's
entry function (case_entry: it builds the row dict that Tuplex passes, as NES must) on each row, best of 3 passes. The
runner compiles the same entry function as CREATE FUNCTION does (COMPILER CODON PYTHON_COMPAT) and calls it on each row,
5 timed rounds. Prints one JSON line: CPython ns per row, the runner's JSON, and whether the results are equal.
"""

import importlib.util
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
FUZZ = os.path.abspath(os.path.join(HERE, "../../fuzz"))
PYUDFS = os.path.abspath(os.path.join(HERE, "../../../../nes-systests/udf/pyudfs"))
sys.path.insert(0, FUZZ)
import codon_diff  # noqa: E402

MIN_ROWS = 200_000


def cpython_ns(function, rows):
    best = None
    for _ in range(3):
        started = time.perf_counter_ns()
        for row in rows:
            function(*row)
        per_row = (time.perf_counter_ns() - started) / len(rows)
        best = per_row if best is None else min(best, per_row)
    return round(best, 1)


def same(target, reference, returns):
    """The runner prints a FLOAT64 result in the shortest form (145, not 145.0): compare FLOAT64 results as numbers."""
    if returns == "FLOAT64" and "\\N" not in (target, reference):
        return float(target) == float(reference)
    return target == reference


def main():
    path, runner, work = sys.argv[1:4]
    os.makedirs(work, exist_ok=True)
    header = codon_diff.parse_case(path)
    inputs = [tuple(row) for row in header["inputs"]]
    inputs = [row for row in inputs if all(v is not None and (not isinstance(v, str) or v.isascii()) for v in row)]
    rows = inputs * -(-MIN_ROWS // len(inputs))
    name = os.path.splitext(os.path.basename(path))[0]
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    entry = getattr(module, header["entry"])
    expected = [codon_diff.format_result(entry(*row), header["returns"]) for row in inputs]
    record = {"case": os.path.basename(path), "entry": header["entry"], "input_rows": len(inputs), "rows": len(rows),
              "cpython_entry_ns": cpython_ns(entry, rows)}
    rows_tsv = os.path.join(work, name + ".tsv")
    with open(rows_tsv, "w", encoding="utf-8") as file:
        for row in rows:
            file.write("\t".join(codon_diff.format_input(v, k) for v, k in zip(row, header["args"])) + "\n")
    out_path = os.path.join(work, name + ".out")
    command = [runner, "--compiler", "Codon", "--entrypoint", f"real_udfs.literature.{name}.{header['entry']}",
               "--import-path", PYUDFS, "--returns", header["returns"], "--input", rows_tsv, "--rounds", "5",
               "--escaped", "1", "--output", out_path, "--compile-cache", "0", "--python-compat", "1"]
    for index, kind in enumerate(header["args"]):
        command += ["--arg", f"column:{index}:{kind}"]
    done = subprocess.run(command, capture_output=True, text=True, timeout=600)
    record["runner_rc"] = done.returncode
    lines = done.stdout.strip().splitlines()
    try:
        record["codon"] = json.loads(lines[-1])
    except (IndexError, json.JSONDecodeError):
        record["stderr"] = done.stderr[-2000:]
    if os.path.exists(out_path):
        with open(out_path, encoding="utf-8") as file:
            out = file.read().splitlines()
        record["equal"] = len(out) == len(rows) and all(
            same(a, b, header["returns"]) for a, b in zip(out, expected * (len(rows) // len(inputs))))
        os.remove(out_path)
    os.remove(rows_tsv)
    print(json.dumps(record))


if __name__ == "__main__":
    main()
