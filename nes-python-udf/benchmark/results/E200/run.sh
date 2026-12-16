#!/bin/bash
# E200: the hand rewrites of 13 UDFBench UDFs for Tuplex 0.3.6 (udfbench_tuplex/): their check against the originals
# in CPython, the probe of the Tuplex subset, and 3 rounds of the 13 UDFs in Tuplex with the CPython times of the
# original and the rewrite. One process per UDF and round, CPUs 36-39 (node 2), after they were quiet.
# Needs the venv of E199: uv venv -p 3.11 /tmp/E199-tuplex-venv && VIRTUAL_ENV=/tmp/E199-tuplex-venv uv pip install tuplex==0.3.6
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
BENCH=$HERE/../..
REWRITES=$BENCH/udfbench_tuplex
PY=${TUPLEX_PYTHON:-/tmp/E199-tuplex-venv/bin/python}
CPUS=${CPUS:-36-39}
NODE=${NODE:-2}
ROUNDS=${ROUNDS:-3}
WORK=/tmp/E200-work
mkdir -p "$WORK"
git -C "$BENCH" rev-parse HEAD > "$HERE/commit.txt"
uptime > "$HERE/uptime_start.txt"

# 1. the rewrites against the originals, in CPython
python3 "$REWRITES/check_rewrites.py" > "$HERE/check.txt" 2>&1 || echo "check_rewrites: differences, see check.txt"

# 2. the probe of the Tuplex subset, one process per probe
{
  for name in $(grep -oE "^def p_[a-z_0-9]+" "$REWRITES/probe/probes.py" | cut -c5-); do
    (cd "$WORK" && taskset -c $CPUS timeout 300 "$PY" "$REWRITES/probe/run_probe.py" "$name" 2>/dev/null) || echo "$name CRASH rc=$?"
  done
  for probe in "annotations ann_opt" "annotations noann_opt" "annotations ann_noopt" "annotations noann_noopt" \
               "strings notin" "strings not_in2" "strings ldict_in" "strings lfind" "strings fsw" "strings fsw_noand" "strings fsw_nofirst" "strings ne" "strings ne_upper" "strings eq_upper"; do
    (cd "$WORK" && taskset -c $CPUS timeout 300 "$PY" "$REWRITES/probe/run_annotations.py" $probe 2>/dev/null) || echo "$probe CRASH rc=$?"
    grep -E "\[error\]|Details:" "$REWRITES/probe/probe.log" | head -3 | sed 's/^/    /'
  done
} > "$HERE/probe.txt" 2>&1
rm -f "$REWRITES/probe/probe.log"

# 3. the rewrites in Tuplex, rounds of all 13
rm -f "$HERE/rewritten.jsonl"
UDFS=$(cd "$REWRITES" && ls *.py | grep -v check_rewrites | sed 's/\.py$//')
QUIET_CPUS=$CPUS python3 "$HERE/wait_quiet.py"
for round in $(seq 1 $ROUNDS); do
  for udf in $UDFS; do
    rc=0
    out=$(cd "$WORK" && numactl --membind=$NODE taskset -c $CPUS timeout 900 "$PY" "$BENCH/fuzz/tuplex_case.py" udfbench "$udf" rewritten) || rc=$?
    if [ -n "$out" ]; then
      echo "$out" | python3 -c "import json, sys; r = json.loads(sys.stdin.read()); r['round'] = $round; print(json.dumps(r))"
    else
      echo "{\"udf\": \"$udf\", \"variant\": \"rewritten\", \"round\": $round, \"return_code\": $rc}"
    fi >> "$HERE/rewritten.jsonl"
    echo "round $round $udf rc=$rc"
  done
done > "$HERE/run.log" 2>&1
uptime > "$HERE/uptime_end.txt"
rm -f /tmp/tuplex-*.log
