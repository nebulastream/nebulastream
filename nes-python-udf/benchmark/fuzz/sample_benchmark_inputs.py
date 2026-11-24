# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Writes cases/benchmark.json: the UDFs of the benchmark suite with input rows for codon_diff.py.

- UDFBench (nes-systests/benchmark/UdfBenchCodonNumba.test): each INLINE UDF with its declared types, and input rows taken
  from the data that the test's queries give it (the same columns and constants), at even steps through the file. The
  adapted addnoise is not included: it adds random noise (random.gauss), so its result cannot equal CPython's.
- The INLINE UDFs of benchmark/PythonUdf.test and PythonUdfInline.test with an `AS $python$` body; their inputs are the
  random rows of codon_diff.py.

The data is downloaded (nes-systests/testdata/large/streamudfbench holds only checksums). Run it once when the benchmark
changes, with the data directory that holds large/streamudfbench/tiny:
    python3 -I sample_benchmark_inputs.py /dev/shm/streamudfbench-data
"""

import csv
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
ROWS_PER_UDF = 40


def convert(value, kind):
    if kind == "VARSIZED":
        return value
    if kind in ("INT32", "INT64", "UINT64"):
        return int(value)
    if kind == "FLOAT64":
        return float(value)
    if kind == "BOOLEAN":
        return value == "true"
    raise ValueError(kind)


def udfbench(data_dir):
    test = open(os.path.join(REPO, "nes-systests/benchmark/UdfBenchCodonNumba.test")).read()
    sources = {}
    for name, columns in re.findall(r"CREATE LOGICAL SOURCE (\w+)\((.*?)\);", test, re.S):
        sources[name] = [(c.split()[0], c.split()[1]) for c in " ".join(columns.split()).split(", ")]
    files = dict(re.findall(r"CREATE PHYSICAL SOURCE FOR (\w+) TYPE File.*?\nATTACH FILE (\S+)", test))
    functions = {}
    for name, params, returns, entry in re.findall(
            r"CREATE FUNCTION (\w+) \((.*?)\) RETURNS (\w+) EXECUTION INLINE ENTRYPOINT '([\w.]+)';", test):
        kinds = [p.split()[1] for p in params.split(", ")]
        functions[name] = (kinds, returns, entry)
    cases = []
    for name, args, source in re.findall(r"SELECT id, (\w+)\((.*?)\) AS r FROM (\w+) INTO Void\(\);", test):
        if source.endswith("_x10") or name not in functions:
            continue
        kinds, returns, entry = functions[name]
        columns = dict((c, i) for i, (c, _) in enumerate(sources[source]))
        rows = list(csv.reader(open(os.path.join(data_dir, files[source]), newline="", encoding="utf-8"),
                               delimiter="\t", quoting=csv.QUOTE_NONE))
        # Rows whose argument columns are not empty, at even steps through the file, and two with an empty one (if any).
        used = [columns[a.strip()] for a in args.split(",") if a.strip() in columns]
        full = [r for r in rows if all(r[i] != "" for i in used)]
        empty = [r for r in rows if any(r[i] == "" for i in used)][:2]
        step = max(1, len(full) // (ROWS_PER_UDF - len(empty)))
        inputs = []
        for row in full[::step][:ROWS_PER_UDF - len(empty)] + empty:
            values = []
            for arg, kind in zip([a.strip() for a in args.split(",")], kinds):
                if arg in columns:
                    text = row[columns[arg]]
                    if text == "" and kind != "VARSIZED":
                        break
                    values.append(convert(text, kind))
                elif arg.startswith("'"):
                    values.append(arg[1:-1])
                else:
                    values.append(convert(re.match(r"\w+\((.*)\)", arg).group(1), kind))
            else:
                inputs.append(values)
        module, function = entry.rsplit(".", 1)
        cases.append({"name": "udfbench_" + function, "module": "nes-systests/udf/pyudfs/" + module.replace(".", "/") + ".py",
                      "entry": function, "args": kinds, "returns": returns, "rows": 0, "inputs": inputs})
    return cases


def micro():
    cases = []
    seen = set()
    for test in ("PythonUdf.test", "PythonUdfInline.test"):
        text = open(os.path.join(REPO, "nes-systests/benchmark", test)).read()
        for name, params, returns, body in re.findall(
                r"CREATE FUNCTION (\w+) \(([^)\n]*)\) RETURNS (\w+) EXECUTION INLINE AS \$python\$\n(.*?)\$python\$;", text, re.S):
            if name in seen:
                continue
            seen.add(name)
            names = [p.split()[0] for p in params.split(", ")]
            kinds = [p.split()[1] for p in params.split(", ")]
            cases.append({"name": "micro_" + name, "source": f"def udf({', '.join(names)}):\n{body}", "entry": "udf",
                          "args": kinds, "returns": returns, "rows": None, "inputs": []})
    return cases


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    cases = udfbench(sys.argv[1]) + micro()
    with open(os.path.join(HERE, "cases", "benchmark.json"), "w", encoding="utf-8") as out:
        json.dump(cases, out, indent=1, ensure_ascii=False)
        out.write("\n")
    print(f"{len(cases)} benchmark cases")


if __name__ == "__main__":
    main()
