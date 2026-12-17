#!/bin/bash
# E203: Codon (nes-python-udf-runner, COMPILER CODON PYTHON_COMPAT) and CPython 3.11 on the 40 Tuplex benchmark UDFs of
# the real-UDF corpus, on the rows of E201 (case inputs repeated to 200,000 rows), to compare with Tuplex (E201).
# One process per UDF (5 timed runner rounds, CPython best of 3 passes), CPUs 36-39, membind node 2, as E201.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
BENCH=$HERE/../..
CASES=$BENCH/../../nes-systests/udf/pyudfs/real_udfs/literature
PY=${CPYTHON:-/tmp/E199-tuplex-venv/bin/python}
RUNNER=${RUNNER:-$BENCH/../../cmake-build-relwithdebinfo-libstdcxx-none/nes-python-udf/benchmark/runner/nes-python-udf-runner}
CPUS=${CPUS:-36-39}
NODE=${NODE:-2}
ROUNDS=${ROUNDS:-1}
PATTERN=${PATTERN:-tuplex_*.py}
OUT=${OUT:-$HERE/codon.jsonl}
WORK=/tmp/E203-work
git -C "$BENCH" rev-parse HEAD > "$HERE/commit.txt"
uptime > "$HERE/uptime_start.txt"
rm -f "$OUT"
QUIET_CPUS=$CPUS python3 "$HERE/wait_quiet.py"
for round in $(seq 1 $ROUNDS); do
  for path in "$CASES"/$PATTERN; do
    rc=0
    out=$(numactl --membind=$NODE taskset -c $CPUS timeout 900 "$PY" -I "$HERE/bench.py" "$path" "$RUNNER" "$WORK") || rc=$?
    if [ -n "$out" ]; then
      echo "$out" | python3 -c "import json, sys; r = json.loads(sys.stdin.read()); r['round'] = $round; r['return_code'] = $rc; print(json.dumps(r))"
    else
      echo "{\"case\": \"$(basename "$path")\", \"round\": $round, \"return_code\": $rc}"
    fi >> "$OUT"
    echo "round $round $(basename "$path") rc=$rc"
  done
done
uptime > "$HERE/uptime_end.txt"
