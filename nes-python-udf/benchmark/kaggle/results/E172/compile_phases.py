# E172: Codon compile time of the cases in ../../cases/compile by phase, repeated. Each run is a fresh nes-python-udf-runner process (compile cache off,
# PYTHON_COMPAT) on one CPU; the first run of each case is a warm-up and is not kept. The phases come from the "[PythonUDF] Phases" line of NES; "rest" is
# the total of NES's line minus the sum of the phases. Usage: compile_phases.py BUILD OUT.jsonl RUNS CPU CASE ...
import json, os, re, subprocess, sys, tempfile, time
build, out, runs, cpu, cases = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5:]
here = os.path.dirname(os.path.abspath(__file__)); kaggle = os.path.dirname(os.path.dirname(here))
runner = os.path.join(build, "nes-python-udf/benchmark/runner/nes-python-udf-runner")
commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=here).stdout.strip()
rows = tempfile.NamedTemporaryFile("w", suffix=".tsv", delete=False); rows.write("0\n"); rows.close()
total_re = re.compile(r"Compiled '[^']+' with Codon in ([0-9.]+) ms")
phase_re = re.compile(r"Phases of '[^']+' in ms: (.*)")
with open(out, "a") as sink:
    for case in cases:
        for run in range(runs + 1):
            command = ["taskset", "-c", cpu, runner, "--compiler", "Codon", "--entrypoint", f"{case}.f", "--import-path", os.path.join(kaggle, "cases/compile"),
                       "--import-path", os.path.join(kaggle, "udfs"), "--returns", "VARSIZED", "--input", rows.name, "--rounds", "0", "--escaped", "1",
                       "--output", os.devnull, "--compile-cache", "0", "--arg", "column:0:INT64", "--python-compat", "1"]
            started = time.time(); done = subprocess.run(command, capture_output=True, text=True); wall = time.time() - started
            totals = [float(t) for t in total_re.findall(done.stderr)]
            phases = [dict((k.strip(), float(v)) for k, v in (p.rsplit(" ", 1) for p in line.split(", "))) for line in phase_re.findall(done.stderr)]
            if done.returncode or not totals:
                print(case, "failed:", done.stderr[-2000:], file=sys.stderr); break
            runner_json = json.loads(done.stdout.strip().splitlines()[-1])
            # One UDF per case; with several compiled functions, the largest counts.
            i = max(range(len(totals)), key=lambda j: totals[j]); p = phases[i]
            record = {"case": case, "run": run, "warmup": run == 0, "commit": commit, "cpu": cpu, "wall_s": wall, "total_ms": totals[i], "phases_ms": p,
                      "rest_ms": totals[i] - sum(p.values()), "runner": {k: runner_json.get(k) for k in ("load_ms", "compile_ms", "jit_ms")},
                      "compiled_udfs": len(totals)}
            sink.write(json.dumps(record) + "\n"); sink.flush()
            print(f"{case:14} run {run} total {totals[i] / 1000:6.2f} s rest {record['rest_ms'] / 1000:5.2f} s jit {runner_json.get('jit_ms', 0) / 1000:5.2f} s | "
                  + " ".join(f"{k} {v / 1000:.2f}" for k, v in p.items() if v >= 50), flush=True)
