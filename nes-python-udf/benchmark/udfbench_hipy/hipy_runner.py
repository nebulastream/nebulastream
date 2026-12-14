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
"""Times the UDFBench scalar UDFs in HiPy without a LingoDB query, as nes-python-udf-runner times Codon and Numba.

Per UDF:
  1. the module of hipy_udfbench.py (the unchanged UDFBench file, @hipy.compiled_function, an entry ub_<name> that passes
     None for `self` and the query's constants) to MLIR with HiPy's compile.py, without fallback;
  2. the MLIR to LLVM IR with LingoDB's passes (lower.sh), plus nes_hipy_entry, a wrapper with a fixed C signature;
  3. opt -O3 and llc -O3 (as the runner's JIT at -O3), linked with driver.cpp and LingoDB's runtime (the objects and
     libraries of LingoDB's run-sql, without its main);
  4. the driver over the rows of interpreters.py (rows with a NULL argument skipped), round 0 plus ROUNDS timed rounds,
     more until they take MIN_SECONDS (driver.cpp);
  5. round 0's results against CPython's (the same function in this process).
Runs in the lingodb-dev image with the hipy venv's Python (see results/E192/run.sh).

    hipy_runner.py WORK_DIR OUT.jsonl [UDF ...]
"""
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "../udfbench_numba"))
import udfs  # noqa: E402
from hipy_udfbench import LIBS, SCALAR, decorate, returns, same  # noqa: E402

LINGODB = os.environ.get("LINGODB", "/data-ssd/lukas/lingodb-hipy/lingo-db")
BUILD = os.path.join(LINGODB, "build/lingodb-release")
HIPY = os.path.join(LINGODB, "vendored/hipy")
LLVM = "/usr/lib/llvm-20/bin"
ROUNDS = int(os.environ.get("ROUNDS", "3"))
RETURN = {"VARSIZED": "s", "INT32": "i", "INT64": "i", "FLOAT64": "f"}
KIND = {"str": "s", "int": "i", "float": "f"}
LLVM_ARGUMENT = {"s": "i128", "i": "i64", "f": "double"}


def sh(command, **kwargs):
    return subprocess.run(command, check=True, capture_output=True, text=True, **kwargs)


def link_command():
    """LingoDB's link command of run-sql, as a list."""
    line = sh(["ninja", "-C", BUILD, "-t", "commands", "run-sql"]).stdout.strip().split("\n")[-1]
    return line.split("&&")[1].strip().split()


def flags_of_runtime():
    commands = json.load(open(os.path.join(BUILD, "compile_commands.json")))
    command = next(c["command"] for c in commands if c["file"].endswith("src/runtime/StringRuntime.cpp")).split()
    keep = [f for f in command[1:] if f.startswith(("-D", "-I", "-std=", "-O")) or f == "-isystem"]
    out, i = [], 0
    while i < len(command):
        if command[i] == "-isystem":
            out += command[i:i + 2]
            i += 2
            continue
        if command[i] in keep and command[i] != "-isystem":
            out.append(command[i])
        i += 1
    return out


def entry_wrapper(ll, function, kinds):
    """nes_hipy_entry(ptr arguments, ptr result): loads the arguments (16-byte slots), calls, stores the result."""
    match = re.search(rf"^define (.+?) @{function}\((.*?)\)", ll, re.MULTILINE)
    if not match:
        raise RuntimeError(f"no {function} in the LLVM IR")
    result_type, parameters = match.group(1), match.group(2)
    types = [p.split()[0] for p in parameters.split(",") if p.strip()]
    expected = [LLVM_ARGUMENT[k] for k in kinds]
    if types != expected:
        raise RuntimeError(f"{function}: parameters {types}, expected {expected}")
    lines = ["define void @nes_hipy_entry(ptr %args, ptr %out) {"]
    values = []
    for i, t in enumerate(types):
        lines.append(f"  %p{i} = getelementptr i8, ptr %args, i64 {16 * i}")
        lines.append(f"  %v{i} = load {t}, ptr %p{i}, align 8")
        values.append(f"{t} %v{i}")
    lines.append(f"  %r = call {result_type} @{function}({', '.join(values)})")
    lines.append(f"  store {result_type} %r, ptr %out, align 8")
    lines += ["  ret void", "}"]
    return "\n".join(lines) + "\n", result_type


def escape(text):
    return text.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")


def unescape(text):
    return re.sub(r"\\(.)", lambda m: {"t": "\t", "n": "\n", "r": "\r"}.get(m.group(1), m.group(1)), text)


def one(work, name, link, cxxflags, driver_object):
    source, columns, kinds = udfs.UDFS[name]
    rows = [row for row in udfs.inputs(name) if all(value is not None for value in row)]
    variable = [i for i, column in enumerate(columns) if not column.startswith("='")]
    record = {"udf": name, "rows": len(rows)}
    directory = os.path.join(work, name)
    os.makedirs(directory, exist_ok=True)
    parameters = [f"a{k}" for k in range(len(variable))]
    call, k = [], 0
    for column in columns:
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
    open(os.path.join(directory, "udf.py"), "w").write(module)
    argument_kinds = "".join(KIND[kinds[i]] for i in variable)
    hipy_types = json.dumps(["str" if c == "s" else "int" if c == "i" else "float" for c in argument_kinds])
    function = f"ub_{name}"
    started = time.perf_counter()
    try:
        sh([sys.executable, os.path.join(HIPY, "compile.py"), os.path.join(directory, "udf.py"), function, hipy_types,
            function, "nofallback", os.path.join(directory, "udf.mlir")], cwd=HIPY)
    except subprocess.CalledProcessError as error:
        record["error"] = "hipy compile: " + (error.stdout + error.stderr).strip().split("\n")[-1][:300]
        return record
    record["hipy_ms"] = round((time.perf_counter() - started) * 1000, 1)
    started = time.perf_counter()
    try:
        sh([os.path.join(HERE, "lower.sh"), os.path.join(BUILD, "mlir-db-opt"), os.path.join(directory, "udf.mlir"),
            os.path.join(directory, "udf.ll")])
        ll = open(os.path.join(directory, "udf.ll")).read()
        wrapper, result_type = entry_wrapper(ll, f"{function}_{function}", argument_kinds)
        open(os.path.join(directory, "udf.ll"), "a").write("\n" + wrapper)
        sh([f"{LLVM}/opt", "-O3", os.path.join(directory, "udf.ll"), "-o", os.path.join(directory, "udf.opt.bc")])
        sh([f"{LLVM}/llc", "-O3", "-relocation-model=pic", "-filetype=obj", os.path.join(directory, "udf.opt.bc"), "-o",
            os.path.join(directory, "udf.o")])
    except (subprocess.CalledProcessError, RuntimeError) as error:
        text = (error.stdout + error.stderr) if isinstance(error, subprocess.CalledProcessError) else str(error)
        record["error"] = "lowering: " + text.strip().split("\n")[0][:300]
        return record
    record["lower_ms"] = round((time.perf_counter() - started) * 1000, 1)
    record["result_type"] = result_type
    returned = RETURN[returns()[name]]
    if returned in "if" and result_type in ("i64", "double"):
        returned = returned.upper()  # not nullable
    if returned == "s" and result_type != "i128" or returned in "if" and not result_type.startswith("{ i1,"):
        record["error"] = f"return type {result_type} for {returns()[name]}"
        return record
    binary = os.path.join(directory, "driver")
    command = link[:]
    main_object = next(i for i, part in enumerate(command) if part.endswith("run-sql.cpp.o"))
    command[main_object:main_object + 1] = [driver_object, os.path.join(directory, "udf.o")]
    command[command.index("-o") + 1] = binary
    command = [part for part in command if not part.startswith("-Wl,--dependency-file") and "link.d" not in part
               and part != "--dependency-file=src/tools/CMakeFiles/run-sql.dir/link.d"]
    try:
        sh(command, cwd=BUILD)
    except subprocess.CalledProcessError as error:
        record["error"] = "link: " + (error.stdout + error.stderr).strip()[:300]
        return record
    with open(os.path.join(directory, "args.tsv"), "w", encoding="utf-8", errors="surrogateescape") as file:
        for row in rows:
            file.write("\t".join(escape(str(row[i]) if kinds[i] != "float" else repr(row[i])) for i in variable) + "\n")
    out = os.path.join(directory, "out.txt")
    completed = subprocess.run([binary, os.path.join(directory, "args.tsv"), argument_kinds, returned, str(ROUNDS), out],
                               capture_output=True, text=True)
    lines = [line for line in completed.stdout.splitlines() if line.startswith("{")]
    if completed.returncode != 0 or not lines:
        record["error"] = f"driver rc {completed.returncode}: " + (completed.stderr.strip()[-300:])
        return record
    record |= json.loads(lines[-1])
    got = open(out, encoding="utf-8", errors="surrogateescape").read().split("\n")[:-1]
    reference = udfs.function(name)
    mismatches, examples = 0, []
    for row, text in zip(rows, got):
        try:
            expected = reference(None, *row)
        except Exception as error:  # noqa: BLE001
            expected = f"raises {type(error).__name__}"
        value = None if text == "\\N" else unescape(text) if returned == "s" else int(text) if returned in "iI" else float(text)
        if not same(expected, value, name):
            mismatches += 1
            if len(examples) < 3:
                examples.append({"row": [str(v)[:60] for v in row], "expected": str(expected)[:80], "got": str(value)[:80]})
    record["mismatches"] = mismatches + abs(len(got) - len(rows))
    record["examples"] = examples
    return record


def main():
    work, out = sys.argv[1], sys.argv[2]
    names = sys.argv[3:] or sorted(udfs.UDFS)
    os.makedirs(work, exist_ok=True)
    link = link_command()
    driver_object = os.path.join(work, "driver.o")
    sh(["/usr/bin/clang++-20", *flags_of_runtime(), "-c", os.path.join(HERE, "driver.cpp"), "-o", driver_object])
    for name in names:
        record = one(work, name, link, None, driver_object)
        record["python"] = sys.version.split()[0]
        print(json.dumps(record), flush=True)
        with open(out, "a") as file:
            file.write(json.dumps(record) + "\n")


if __name__ == "__main__":
    main()
