# E175: Codon compiles of several UDFs in one systest process (the order of the CREATE FUNCTION lines in ORDER.test), repeated.
# Each run is a fresh systest process on CPUs 8-11, compile cache off; run 0 is a warm-up. Usage: run.py BUILD OUT.jsonl RUNS ORDER ...
import json, os, re, subprocess, sys, tempfile, time
build, out, runs, orders = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4:]
here = os.path.dirname(os.path.abspath(__file__)); kaggle = os.path.dirname(os.path.dirname(here))
commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=here).stdout.strip()
phase_re = re.compile(r"Phases of '__nes_python_udf_registered_(\d+)' in ms: (.*)")
size_re = re.compile(r"Sizes of .__nes_python_udf_registered_(\d+).: (.*)")
total_re = re.compile(r"Compiled '__nes_python_udf_registered_(\d+)' with Codon in ([0-9.]+) ms")
with open(out, "a") as sink:
    for run in range(runs + 1):
        for order in orders:
            test = os.path.join(here, f"{order}.test")
            cases = re.findall(r"ENTRYPOINT '(\w+)\.f'", open(test).read())
            cache = tempfile.mkdtemp(prefix="E175-cache-", dir="/tmp/claude-2545")
            command = ["taskset", "-c", "8-11", "nes-systests/systest/systest", "-t", test, "--udf-import-path", os.path.join(kaggle, "cases/compile"),
                       "--udf-import-path", os.path.join(kaggle, "udfs"), "--workingDir", "/tmp/claude-2545/E175-wd", "--", "--worker.python_udf.compile_cache=false"]
            started = time.time(); done = subprocess.run(command, capture_output=True, text=True, cwd=build, env=dict(os.environ, XDG_CACHE_HOME=cache))
            wall = time.time() - started
            log = done.stdout + done.stderr
            totals = {int(i): float(t) for i, t in total_re.findall(log)}
            phases = {int(i): dict((k.strip(), float(v)) for k, v in (p.rsplit(" ", 1) for p in line.split(", "))) for i, line in phase_re.findall(log)}
            sizes = {int(i): line for i, line in size_re.findall(log)}
            ok = done.returncode == 0 and "PASSED" in log and len(totals) == len(cases)
            if not ok: print(order, run, "failed:", log[-1500:], file=sys.stderr)
            for i, case in enumerate(cases):
                if i not in totals: continue
                rec = {"order": order, "run": run, "warmup": run == 0, "position": i + 1, "case": case, "commit": commit, "total_ms": totals[i],
                       "phases_ms": phases[i], "sizes": sizes.get(i), "rest_ms": totals[i] - sum(phases[i].values()), "wall_s": wall, "ok": ok}
                sink.write(json.dumps(rec) + "\n")
            sink.flush()
            print(f"run {run} {order:12} wall {wall:5.1f} s | " + " ".join(f"{c} {totals.get(i, 0) / 1000:.2f}" for i, c in enumerate(cases)), flush=True)
