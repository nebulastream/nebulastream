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

"""Sorts the failed compiles of codon_compile_survey.py into reason classes and writes them as CSV (one row per UDF).

Classes:
    third-party library   import of a library that is not in Codon (transformers, shapely, ...)
    stdlib module         import of a standard-library module that Codon does not have (urllib.parse, binascii, ...)
    stdlib API            a function, method or attribute of the standard library or builtins that Codon does not have
    static typing         a construct that Codon's static types reject (mixed types, None-typed containers, ...)
    syntax                the parser rejects the code
    external C function   the UDF needs a C function of the Codon runtime that the NES ABI does not export
    framework API         a name of a UDF framework (PySpark, ...) that the module expects from its host
    shim gap              the NES Codon shims of torch/scipy (nes-codon-plugins) lack a function, attribute or keyword
    import in function    NES rejects an import inside a function that Codon cannot hoist (the module does not resolve)
    pandas UDF            a vectorized UDF that takes pandas Series (EXECUTION IN_PROCESS only), not for Codon
    harness               the survey gave a wrong signature (CHAR BYTES read as CHAR); not a Codon reason

Usage: classify_compile_survey.py SURVEY.jsonl OUT.csv
"""

import collections
import csv
import json
import re
import sys

STDLIB = set(sys.stdlib_module_names)
FRAMEWORK_NAMES = {"Column", "F", "udf", "pandas_udf", "spark"}


def classify(record):
    reason = re.sub(r"\s*\(/[^)]*\)", "", record.get("reason", ""))
    if record["status"] != "reject":
        return "", ""
    if record["uid"].startswith("systest:pandas_udfs."):
        return "pandas UDF", "pandas Series API on a scalar"
    if record["uid"].startswith("systest:varsized_types.char_"):
        return "harness", "CHAR signature"
    if "imports a module inside function" in reason:
        return "import in function", re.search(r"inside function '(\w+)'", reason).group(1)
    match = re.search(r"cannot import name '(\w+)' from 'nes-codon-plugins\.([\w.]+?)(?:\.__init__)?'", reason)
    if match:
        return "shim gap", f"{match.group(2)}.{match.group(1)}"
    match = re.search(r"'(\w+)' is an invalid keyword argument for (\w+)\(\)", reason)
    if match and record["set"] == "ml":
        return "shim gap", f"torch {match.group(2)}({match.group(1)}=)"
    match = re.search(r"'Tensor\[[^']*\]' object has no attribute '(\w+)'", reason)
    if match:
        return "shim gap", f"torch Tensor.{match.group(1)}"
    match = re.search(r"no module named '([\w.]+)'", reason)
    if match:
        module = match.group(1)
        if module.split(".")[0] in STDLIB:
            return "stdlib module", module
        return "third-party library", module.split(".")[0]
    match = re.search(r"cannot import name '(\w+)' from '([\w.]+)'", reason)
    if match:
        return "stdlib API", f"{match.group(2)}.{match.group(1)}"
    match = re.search(r"'(\w+)' object has no attribute '(\w+)'", reason)
    if match:
        return "stdlib API", f"{match.group(1)}.{match.group(2)}"
    match = re.search(r"name '(\w+)' is not defined", reason)
    if match:
        name = match.group(1)
        return ("framework API" if name in FRAMEWORK_NAMES else "stdlib API"), name
    match = re.search(r"(\w+)\(\) missing \d+ required positional argument", reason)
    if match:
        return "stdlib API", f"{match.group(1)}() with one argument"
    if "syntax error" in reason:
        return "syntax", reason.split("Could not parse Python UDF: ")[-1].split(";")[0].strip()
    match = re.search(r"unsupported external functions (\w+)", reason)
    if match:
        return "external C function", match.group(1)
    detail = reason.split("Could not parse Python UDF: ")[-1].split(" ; during")[0].strip()
    return "static typing", detail


def main():
    records = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8")]
    classes = collections.Counter()
    with open(sys.argv[2], "w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerow(["uid", "set", "status", "class", "detail", "reason"])
        for record in records:
            cls, detail = classify(record)
            classes[(record["set"] if cls else "", cls)] += 1 if cls else 0
            writer.writerow([record["uid"], record["set"], record["status"], cls, detail,
                             re.sub(r"\s*\(/[^)]*\)", "", record.get("reason", ""))[:500]])
    print(json.dumps(collections.Counter(r["status"] for r in records)))


if __name__ == "__main__":
    main()
