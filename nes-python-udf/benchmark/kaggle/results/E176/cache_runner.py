# E176 (copy of E173/cache_runner.py): the Codon compile cache in nes-python-udf-runner. For each round and case: an empty cache directory (XDG_CACHE_HOME), then one run
# that compiles (miss) and two runs that load the entry (hit). Each run is a fresh process on one CPU, PYTHON_COMPAT, cases of ../../cases/compile.
# Usage: cache_runner.py BUILD OUT.jsonl ROUNDS CPU CASE ...
import json, os, re, shutil, subprocess, sys, tempfile, time
build, out, rounds, cpu, cases = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5:]
here = os.path.dirname(os.path.abspath(__file__)); kaggle = os.path.dirname(os.path.dirname(here))
runner = os.path.join(build, "nes-python-udf/benchmark/runner/nes-python-udf-runner")
commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=here).stdout.strip()
rows = tempfile.NamedTemporaryFile("w", suffix=".tsv", delete=False); rows.write("0\n"); rows.close()
compiled_re = re.compile(r"Compiled '[^']+' with Codon in ([0-9.]+) ms")
loaded_re = re.compile(r"Loaded '[^']+' from the Codon compile cache in ([0-9.]+) ms")
phase_re = re.compile(r"Phases of '[^']+' in ms: (.*)")
with open(out, "a") as sink:
    for rnd in range(rounds):
        for case in cases:
            cache = tempfile.mkdtemp(prefix="E173-cache-", dir="/tmp/claude-2545")
            for run, kind in enumerate(["miss", "hit", "hit"]):
                command = ["taskset", "-c", cpu, runner, "--compiler", "Codon", "--entrypoint", f"{case}.f", "--import-path", os.path.join(kaggle, "cases/compile"),
                           "--import-path", os.path.join(kaggle, "udfs"), "--returns", "VARSIZED", "--input", rows.name, "--rounds", "0", "--escaped", "1",
                           "--output", os.devnull, "--compile-cache", "1", "--arg", "column:0:INT64", "--python-compat", "1"]
                started = time.time()
                done = subprocess.run(command, capture_output=True, text=True, env=dict(os.environ, XDG_CACHE_HOME=cache))
                wall = time.time() - started
                if done.returncode:
                    print(case, kind, "failed:", done.stderr[-2000:], file=sys.stderr); break
                compiled = [float(t) for t in compiled_re.findall(done.stderr)]
                loaded = [float(t) for t in loaded_re.findall(done.stderr)]
                phases = [dict((k.strip(), float(v)) for k, v in (p.rsplit(" ", 1) for p in line.split(", "))) for line in phase_re.findall(done.stderr)]
                runner_json = json.loads(done.stdout.strip().splitlines()[-1])
                size = sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(cache) for f in fs)
                record = {"round": rnd, "case": case, "run": run, "kind": kind, "commit": commit, "cpu": cpu, "wall_s": wall, "compiled_ms": compiled,
                          "loaded_ms": loaded, "phases_ms": phases, "cache_bytes": size,
                          "runner": {k: runner_json.get(k) for k in ("load_ms", "compile_ms", "jit_ms")}}
                sink.write(json.dumps(record) + "\n"); sink.flush()
                print(f"round {rnd} {case:14} {kind:4} wall {wall:6.2f} s compile {sum(compiled) / 1000:6.2f} s load {sum(loaded) / 1000:5.2f} s "
                      f"runner compile {runner_json.get('compile_ms', 0) / 1000:6.2f} s jit {runner_json.get('jit_ms', 0) / 1000:5.2f} s cache {size / 1e6:.1f} MB", flush=True)
            shutil.rmtree(cache, ignore_errors=True)
