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

"""Compile-only survey: compiles every UDF of the UDF inventory with Codon and records why a compile fails.

The inventory (udf_inventory.csv of build_inventory.py) names file, entry function and, for case files, the signature.
UDFs without a signature in the inventory (systest, Kaggle, numerics modules) take it from the CREATE [AGGREGATE|TABLE]
FUNCTION ... ENTRYPOINT 'module.function' statement of a .test file. nes-python-udf-runner compiles scalar UDFs as
CREATE FUNCTION does, with an empty input, so nothing runs. Aggregate and table functions are recorded as "not-scalar":
the runner does not compile them.

Statuses: ok, reject (the compile ended with an error), crash (the runner died on a signal), timeout, no-signature.

Usage, from the repository root:
    codon_compile_survey.py --inventory udf_inventory.csv --build BUILD --results OUT.jsonl [--jobs N] [--timeout S]
"""

import argparse
import concurrent.futures
import csv
import glob
import json
import os
import re
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import codon_diff  # noqa: E402

REPOSITORY = codon_diff.REPOSITORY
PYUDFS = os.path.join(REPOSITORY, "nes-systests/udf/pyudfs")

CREATE = re.compile(r"CREATE\s+(AGGREGATE\s+|TABLE\s+)?FUNCTION\s+\w+\s*\((?P<args>.*?)\)\s*RETURNS\s+(?P<returns>.+?)\s+"
                    r"EXECUTION\s+\w+\s+ENTRYPOINT\s+'(?P<entry>[\w.]+)'(?P<rest>[^;]*);", re.S | re.I)
TYPES = ("VARSIZED", "INT8", "INT16", "INT32", "INT64", "UINT8", "UINT16", "UINT32", "UINT64", "FLOAT32", "FLOAT64",
         "BOOLEAN", "CHAR")


def arg_kind(declaration):
    words = declaration.upper().split()
    kind = next((word for word in words[1:] if word in TYPES), None)
    if kind == "VARSIZED" and "BYTES" in words:
        return "BYTES"
    return kind


def test_signatures():
    """module.function -> list of signatures declared in .test files."""
    found = {}
    for path in glob.glob(os.path.join(REPOSITORY, "nes-systests/**/*.test"), recursive=True) + \
            glob.glob(os.path.join(REPOSITORY, "nes-python-udf/**/*.test"), recursive=True):
        text = open(path, encoding="utf-8", errors="replace").read()
        for match in CREATE.finditer(text):
            declared = [part for part in match.group("args").split(",") if part.strip()]
            kinds = [arg_kind(part) for part in declared]
            returns = match.group("returns").split()[0].upper()
            table = returns == "TABLE"
            paths = re.findall(r"'([^']*)'\s+AS\s+IMPORT_PATHS", match.group("rest"), re.I)
            found.setdefault(match.group("entry"), []).append({
                "kind": "aggregate" if (match.group(1) or "").strip().upper() == "AGGREGATE" else
                        "table" if (match.group(1) or "").strip() or table else "scalar",
                "args": kinds, "returns": returns, "test": os.path.relpath(path, REPOSITORY), "test_import_paths": paths})
    # signatures of earlier runner command lines in the results (the numeric kernels of E83)
    for path in glob.glob(os.path.join(REPOSITORY, "nes-python-udf/benchmark/results/*.jsonl")):
        for line in open(path, encoding="utf-8", errors="replace"):
            if '"command"' not in line or "nes-python-udf-runner" not in line:
                continue
            try:
                command = json.loads(line)["command"]
            except (ValueError, KeyError):
                continue
            if not isinstance(command, list) or "--entrypoint" not in command or "--returns" not in command:
                continue
            columns = [(int(a.split(":")[1]), a.split(":")[2]) for a in command[1:] if a.startswith("column:")]  # in --arg order
            entry = command[command.index("--entrypoint") + 1]
            if entry not in found:
                found[entry] = [{"kind": "scalar", "args": [kind for _, kind in columns],
                                 "returns": command[command.index("--returns") + 1], "test": os.path.relpath(path, REPOSITORY),
                                 "test_import_paths": []}]
    return found


def parse_signature(path):
    """entry, args, returns and import paths of a case header, without its inputs."""
    header = {"import_paths": []}
    for line in open(path, encoding="utf-8"):
        match = re.match(r"#\s*codon-fuzz(-[\w-]+)?:\s*(.*)$", line.strip())
        if match and not match.group(1):
            header.update(part.partition("=")[::2] for part in match.group(2).split())
        elif match and match.group(1) == "-import-path":
            header["import_paths"].append(os.path.join(REPOSITORY, match.group(2).strip()))
    if not all(key in header for key in ("entry", "args", "returns")):
        return None
    header["args"] = header["args"].split(",")
    return header


def build_cases(inventory, extra_import_paths):
    signatures = test_signatures()
    cases = []
    for row in csv.DictReader(open(inventory, encoding="utf-8")):
        if not row["file"]:
            continue
        path = row["file"] if os.path.isabs(row["file"]) else os.path.join(REPOSITORY, row["file"])
        case = {"uid": row["uid"], "set": row["set"], "file": path, "entry": row["entry"], "import_paths": []}
        header = None
        try:
            header = codon_diff.parse_case(path)
        except OSError:  # an inputs file that prepare.py writes is missing: only the signature matters here
            header = parse_signature(path)
        except ValueError:
            pass
        if header:
            case.update(entry=header["entry"], args=header["args"], returns=header["returns"], kind="scalar",
                        import_paths=header["import_paths"], signature_from="case header")
        elif row["args"]:
            case.update(args=row["args"].split(","), returns=row["returns"], kind="scalar", signature_from="inventory")
        else:
            module = os.path.splitext(os.path.basename(path))[0]
            declared = signatures.get(f"{module}.{row['entry']}", [])
            if not declared:  # the same function in a sibling module (kaggle_numpy.x mirrors kaggle_detection.x)
                for name, entries in signatures.items():
                    if name.rsplit(".", 1)[-1] == row["entry"] and row["entry"] != "udf" and \
                            os.path.exists(os.path.join(os.path.dirname(path), name.rsplit(".", 1)[0] + ".py")):
                        declared = [dict(e, test=e["test"] + f" (as {name})") for e in entries]
                        break
            usable = [s for s in declared if s["kind"] != "scalar" or all(s["args"]) and s["returns"] in TYPES]
            if not usable:
                case.update(kind="unknown", signature_from="none")
            else:
                chosen = usable[0]
                case.update(args=chosen["args"], returns=chosen["returns"], kind=chosen["kind"],
                            signature_from=chosen["test"])
        extra = [directory for prefix, directory in extra_import_paths if row["file"].startswith(prefix)]
        case["import_paths"] = [os.path.dirname(path)] + case["import_paths"] + extra + \
            ([PYUDFS] if path.startswith(PYUDFS) and os.path.dirname(path) != PYUDFS else [])
        cases.append(case)
    return cases


def reason(output):
    """The Codon error of a failed compile, without the runner's prefix."""
    lines = [line for line in output.splitlines() if line.strip()]
    for line in reversed(lines):
        match = re.search(r"Could not compile Python UDF '[^']*': (.*)$", line)
        if match:
            return match.group(1).strip()
    for line in reversed(lines):
        if "error" in line.lower() or "throwed" in line:
            return line.strip()
    return lines[-1].strip() if lines else ""


def compile_case(case, options):
    record = {key: case[key] for key in ("uid", "set", "kind", "signature_from")}
    record["file"] = os.path.relpath(case["file"], REPOSITORY) if case["file"].startswith(REPOSITORY) else case["file"]
    if case["kind"] == "unknown":
        return {**record, "status": "no-signature"}
    if case["kind"] != "scalar":
        return {**record, "status": "not-scalar"}
    module = os.path.splitext(os.path.basename(case["file"]))[0]
    with tempfile.TemporaryDirectory() as work:
        empty = os.path.join(work, "empty.tsv")
        open(empty, "w").close()
        command = [options.runner, "--compiler", "Codon", "--entrypoint", f"{module}.{case['entry']}", "--returns",
                   case["returns"], "--input", empty, "--rounds", "0", "--output", os.path.join(work, "out.tsv"),
                   "--compile-cache", "0", "--python-compat", "0"]
        for path in dict.fromkeys(case["import_paths"]):
            command += ["--import-path", path]
        for index, kind in enumerate(case["args"]):
            command += ["--arg", f"column:{index}:{kind}"]
        record.update(entry=case["entry"], args=case["args"], returns=case["returns"])
        start = time.monotonic()
        try:
            completed = subprocess.run(command, capture_output=True, text=True, timeout=options.timeout, cwd=work)
        except subprocess.TimeoutExpired:
            return {**record, "status": "timeout", "seconds": options.timeout}
    record["seconds"] = round(time.monotonic() - start, 2)
    output = completed.stdout + completed.stderr
    if completed.returncode < 0:
        return {**record, "status": "crash", "signal": -completed.returncode, "reason": reason(output)[:2000]}
    summary = [line for line in completed.stdout.splitlines() if line.startswith("{")]
    if completed.returncode == 0 and summary:
        compile_ms = re.search(r'"compile_ms": ([0-9.]+)', summary[-1])  # the line holds inf: not strict JSON
        return {**record, "status": "ok", "compile_ms": float(compile_ms.group(1)) if compile_ms else None}
    return {**record, "status": "reject", "exit": completed.returncode, "reason": reason(output)[:2000]}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--inventory", required=True)
    parser.add_argument("--build", required=True)
    parser.add_argument("--results", required=True)
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--only", help="regular expression on the uid")
    parser.add_argument("--extra-import-path", action="append", default=[], metavar="PREFIX=DIR",
                        help="add DIR to the import paths of the UDFs whose inventory file starts with PREFIX (for example "
                             "the ml/generated modules of prepare.py, which are not committed)")
    options = parser.parse_args()
    options.runner = os.path.join(os.path.abspath(options.build), "nes-python-udf/benchmark/runner/nes-python-udf-runner")
    cases = build_cases(options.inventory, [tuple(item.split("=", 1)) for item in options.extra_import_path])
    if options.only:
        cases = [case for case in cases if re.search(options.only, case["uid"])]
    counts = {}
    with open(options.results, "w", encoding="utf-8") as out, \
            concurrent.futures.ThreadPoolExecutor(options.jobs) as pool:
        for record in pool.map(lambda case: compile_case(case, options), cases):
            out.write(json.dumps(record) + "\n")
            out.flush()
            counts[record["status"]] = counts.get(record["status"], 0) + 1
    print(json.dumps({"cases": len(cases), **counts}))


if __name__ == "__main__":
    main()
