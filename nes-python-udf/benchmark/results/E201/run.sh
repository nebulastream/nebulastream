#!/bin/bash
# E201: Tuplex 0.3.6 on its own UDFs: the 40 Tuplex benchmark UDFs of the real-UDF corpus
# (nes-systests/udf/pyudfs/real_udfs/literature/tuplex_*.py), called as the Tuplex benchmark scripts call them
# (tuplex_case.py literature): coverage, results against CPython, time per row against CPython. The case inputs
# (5-8 rows each) repeated to 200,000 rows. One process per UDF and round, 3 rounds, CPUs 36-39 (node 2).
# Needs the venv of E199: uv venv -p 3.11 /tmp/E199-tuplex-venv && VIRTUAL_ENV=/tmp/E199-tuplex-venv uv pip install tuplex==0.3.6
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
BENCH=$HERE/../..
CASES=$BENCH/../../nes-systests/udf/pyudfs/real_udfs/literature
PY=${TUPLEX_PYTHON:-/tmp/E199-tuplex-venv/bin/python}
CPUS=${CPUS:-36-39}
NODE=${NODE:-2}
ROUNDS=${ROUNDS:-3}
WORK=/tmp/E201-work
mkdir -p "$WORK"
git -C "$BENCH" rev-parse HEAD > "$HERE/commit.txt"
uptime > "$HERE/uptime_start.txt"
rm -f "$HERE/literature.jsonl"
QUIET_CPUS=$CPUS python3 "$HERE/wait_quiet.py"
for round in $(seq 1 $ROUNDS); do
  for path in "$CASES"/tuplex_*.py; do
    rc=0
    out=$(cd "$WORK" && numactl --membind=$NODE taskset -c $CPUS timeout 600 "$PY" "$BENCH/fuzz/tuplex_case.py" literature "$path") || rc=$?
    if [ -n "$out" ]; then
      echo "$out" | python3 -c "import json, sys; r = json.loads(sys.stdin.read()); r['round'] = $round; r['return_code'] = $rc; print(json.dumps(r))"
    else
      echo "{\"case\": \"$(basename "$path")\", \"round\": $round, \"return_code\": $rc}"
    fi >> "$HERE/literature.jsonl"
    echo "round $round $(basename "$path") rc=$rc"
  done
done > "$HERE/run.log" 2>&1
uptime > "$HERE/uptime_end.txt"
rm -f /tmp/tuplex-*.log
