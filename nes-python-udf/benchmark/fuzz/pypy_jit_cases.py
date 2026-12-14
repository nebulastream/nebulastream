"""Runs harness/pypy_jit_time.py in PyPy on codon_diff.py cases, with the rows codon_diff.py makes for them (E189).

Usage: python3 pypy_jit_cases.py --results OUT.jsonl [--pypy /usr/bin/pypy3] [--jit OPTIONS] [--warmup S] [--timeout S]
           [--rows 300] [--seed 1] --work DIR CASE...
One PyPy process per case, one case at a time. Appends one JSON line per case: the case, the --jit options and the output
of pypy_jit_time.py (or the error).
"""
import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import codon_diff  # noqa: E402
import values  # noqa: E402

TIMER = os.path.join(HERE, "..", "harness", "pypy_jit_time.py")


def rows_of(path, header, options):
    """The rows of codon_diff.run_case for this case."""
    count = options.rows if header["rows"] is None else header["rows"]
    seed = int(hashlib.sha256(f"{options.seed}:{os.path.basename(path)}".encode()).hexdigest()[:8], 16)
    return [list(r) for r in header["inputs"]] + (values.rows(header["args"], count, seed, 0.0) if count else [])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("cases", nargs="+")
    parser.add_argument("--results", required=True)
    parser.add_argument("--work", required=True)
    parser.add_argument("--pypy", default="/usr/bin/pypy3")
    parser.add_argument("--jit", default=None, help="PyPy --jit options, e.g. threshold=1,function_threshold=1")
    parser.add_argument("--warmup", type=float, default=3.0)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--rows", type=int, default=300)
    parser.add_argument("--seed", type=int, default=1)
    options = parser.parse_args()
    for path in options.cases:
        header = codon_diff.parse_case(path)
        work = tempfile.mkdtemp(prefix="pypy-jit-", dir=options.work)
        record = {"case": os.path.relpath(path, codon_diff.REPOSITORY), "compiler": "PyPy", "jit": options.jit}
        try:
            module_path = os.path.join(work, "fc_" + os.path.basename(path))
            shutil.copy(path, module_path)
            rows_path = os.path.join(work, "rows.jsonl")
            with open(rows_path, "w", encoding="utf-8") as file:
                for row in rows_of(path, header, options):
                    file.write(json.dumps(row, ensure_ascii=False) + "\n")
            command = [options.pypy, *(["--jit", options.jit] if options.jit else []), TIMER, "case", module_path,
                       header["entry"], ",".join(header["args"]), rows_path, str(options.warmup)]
            env = dict(os.environ, NES_FUZZ_IMPORT_PATHS=os.pathsep.join(header["import_paths"]))
            done = subprocess.run(command, capture_output=True, text=True, errors="replace", timeout=options.timeout, env=env)
            lines = [line for line in done.stdout.splitlines() if line.startswith("{")]
            if done.returncode == 0 and lines:
                result = json.loads(lines[-1])
                result.pop("case", None)
                record |= {"status": "ok"} | result
            else:
                record |= {"status": "error", "return_code": done.returncode, "detail": (done.stdout + done.stderr)[-1500:]}
        except subprocess.TimeoutExpired:
            record["status"] = "timeout"
        finally:
            shutil.rmtree(work, ignore_errors=True)
        with open(options.results, "a") as sink:
            sink.write(json.dumps(record) + "\n")
        print(json.dumps({k: record.get(k) for k in ("case", "status", "jit_compile_ms", "warmup_extra_ms")}), flush=True)


if __name__ == "__main__":
    main()
