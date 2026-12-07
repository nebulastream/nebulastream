"""Codon compiles of several UDFs in one worker, in the order of the CREATE FUNCTION statements of a systest file, repeated.

Each run is a fresh systest process (pinned with taskset, compile cache off) that writes the statistics of each compile to a file
(worker.python_udf.compile_stats_path). The records go to OUT.jsonl with the test, the run, the commit and whether the run was the warm-up
(run 0). The order matters: the first UDF loads the stdlib, and the modules that a UDF imports go into the base state for the later ones
(E174, E175). harness/compile_phases_chart.py draws the phases.

Usage: compile_order.py --build BUILD --out OUT.jsonl [--runs 5] [--cpus 8-11] [--import-path DIR ...] TEST.test ...
"""
import argparse
import json
import os
import subprocess
import sys
import tempfile
import time

import compile_stats


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--build", required=True, help="the build directory with nes-systests/systest/systest")
    parser.add_argument("--out", required=True)
    parser.add_argument("--runs", type=int, default=5, help="measured runs per test file, after one warm-up")
    parser.add_argument("--cpus", default="8-11")
    parser.add_argument("--import-path", action="append", default=[], help="--udf-import-path of systest")
    parser.add_argument("--option", action="append", default=[], help="another worker option, e.g. --option=worker.python_udf.venv=DIR")
    parser.add_argument("tests", nargs="+")
    arguments = parser.parse_args()
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True,
                            cwd=os.path.dirname(os.path.abspath(__file__))).stdout.strip()
    with open(arguments.out, "a") as sink:
        for run in range(arguments.runs + 1):
            for test in arguments.tests:
                scratch = tempfile.mkdtemp(prefix="compile-order-")
                stats_path = os.path.join(scratch, "compile_stats.jsonl")
                command = ["taskset", "-c", arguments.cpus, os.path.join(arguments.build, "nes-systests/systest/systest"), "-t",
                           os.path.abspath(test), "--workingDir", os.path.join(scratch, "work"),
                           *[flag for path in arguments.import_path for flag in ("--udf-import-path", os.path.abspath(path))], "--",
                           "--worker.python_udf.compile_cache=false", f"--worker.python_udf.compile_stats_path={stats_path}",
                           *[f"--{option}" for option in arguments.option]]
                started = time.time()
                done = subprocess.run(command, capture_output=True, text=True, cwd=arguments.build,
                                      env=dict(os.environ, XDG_CACHE_HOME=os.path.join(scratch, "cache")))
                wall = time.time() - started
                records = compile_stats.read(stats_path) if os.path.exists(stats_path) else []
                if done.returncode or not records:
                    print(f"{test} run {run}: exit {done.returncode}, {len(records)} compiles\n{(done.stdout + done.stderr)[-1500:]}", file=sys.stderr)
                for record in records:
                    sink.write(json.dumps(dict(record, test=os.path.basename(test), run=run, warmup=run == 0, commit=commit,
                                               wall_s=wall, exit=done.returncode)) + "\n")
                sink.flush()
                print(f"run {run} {os.path.basename(test)}: wall {wall:.1f} s | "
                      + " ".join(f"{r['process_index']}:{r['total_ms'] / 1000:.2f}" for r in records), flush=True)
                subprocess.run(["rm", "-rf", scratch])


if __name__ == "__main__":
    main()
