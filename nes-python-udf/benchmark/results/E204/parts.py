"""E204: time each function of variants/e204_parts.py in Codon (nes-python-udf-runner, PYTHON_COMPAT) and in CPython, on the
rows of its Tuplex case (repeated to 200,000 rows). Usage: parts.py RUNNER OUT.jsonl [PYTHON_COMPAT 0|1]. One JSON line per
function: CPython ns per row (best of 3 passes), Codon median ns per row (5 timed rounds), equal results."""
import importlib.util
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "../../../.."))
sys.path.insert(0, os.path.join(REPO, "nes-python-udf/benchmark/fuzz"))
import codon_diff  # noqa: E402

CASES = os.path.join(REPO, "nes-systests/udf/pyudfs/real_udfs/literature")
GROUPS = {"zip": ("zillow_zipcode", "VARSIZED"), "time": ("flights_format_time", "VARSIZED"),
          "price": ("dirty_zillow_price_resolver", "VARSIZED"), "defunct": ("flights_filter_defunct", "BOOLEAN"),
          "cap": ("flights_capwords", "VARSIZED")}
RETURNS = {"zip_dict": "VARSIZED", "zip_int": "INT64", "zip_percent": "VARSIZED", "time_str": "VARSIZED", "cap_split": "INT64",
           "defunct_dict_only": "INT64", "price_full": "INT64"}


def main():
    runner, out_path = sys.argv[1:3]
    compat = sys.argv[3] if len(sys.argv) > 3 else "1"
    spec = importlib.util.spec_from_file_location("e204_parts", os.path.join(HERE, "variants", "e204_parts.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    work = "/tmp/E204-work"
    os.makedirs(work, exist_ok=True)
    with open(out_path, "w") as out:
        only = os.environ.get("PARTS_ONLY")
        for name in [n for n in vars(module) if n.split("_")[0] in GROUPS and callable(getattr(module, n)) and (not only or n == only)]:
            case, returns = GROUPS[name.split("_")[0]]
            returns = RETURNS.get(name, returns)
            header = codon_diff.parse_case(os.path.join(CASES, f"tuplex_{case}.py"))
            inputs = [tuple(r) for r in header["inputs"] if None not in r]
            rows = inputs * -(-200000 // len(inputs))
            function = getattr(module, name)
            best = None
            for _ in range(3):
                started = time.perf_counter_ns()
                for row in rows:
                    function(*row)
                per_row = (time.perf_counter_ns() - started) / len(rows)
                best = per_row if best is None else min(best, per_row)
            expected = [codon_diff.format_result(function(*row), returns) for row in inputs]
            tsv = os.path.join(work, name + ".tsv")
            with open(tsv, "w") as file:
                for row in rows:
                    file.write("\t".join(codon_diff.format_input(v, k) for v, k in zip(row, header["args"])) + "\n")
            result = os.path.join(work, name + ".out")
            command = [runner, "--compiler", "Codon", "--entrypoint", f"e204_parts.{name}", "--import-path",
                       os.path.join(HERE, "variants"), "--returns", returns, "--input", tsv, "--rounds", "5", "--escaped", "1",
                       "--output", result, "--compile-cache", "0", "--python-compat", compat]
            for index, kind in enumerate(header["args"]):
                command += ["--arg", f"column:{index}:{kind}"]
            done = subprocess.run(command, capture_output=True, text=True, timeout=600)
            record = {"function": name, "case": case, "python_compat": compat, "cpython_ns": round(best, 1), "runner_rc": done.returncode}
            try:
                runner_json = json.loads(done.stdout.strip().splitlines()[-1])
                record["codon_ns"] = runner_json["median_ns_per_row"]
                lines = open(result).read().splitlines()[:len(inputs)]
                record["equal"] = lines == expected
                if not record["equal"]:
                    record["codon_out"], record["expected"] = lines, expected
            except (IndexError, ValueError, FileNotFoundError):
                record["stderr"] = done.stderr[-1500:]
            for path in (tsv, result):
                if os.path.exists(path):
                    os.remove(path)
            out.write(json.dumps(record) + "\n")
            out.flush()
            print(name, record.get("cpython_ns"), record.get("codon_ns"), record.get("equal"), flush=True)


if __name__ == "__main__":
    main()
