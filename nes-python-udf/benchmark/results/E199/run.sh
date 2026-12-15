#!/bin/bash
# E199: Tuplex 0.3.6 (CPython 3.11) on the coverage sets: which UDFs it compiles, whether the results equal CPython, and
# its compile time. One process per UDF (fresh tuplex.Context), CPUs 36-39 (node 2), after they were quiet.
# Needs: uv venv -p 3.11 /tmp/E199-tuplex-venv && VIRTUAL_ENV=/tmp/E199-tuplex-venv uv pip install tuplex==0.3.6
# Usage: run.sh [synthetic] [udfbench]
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
BENCH=$HERE/../..
PY=${TUPLEX_PYTHON:-/tmp/E199-tuplex-venv/bin/python}
CPUS=${CPUS:-36-39}
NODE=${NODE:-2}
WORK=/tmp/E199-work
PARTS=${*:-synthetic udfbench}
mkdir -p "$WORK" /tmp/E199-builtins
python3 -I "$BENCH/fuzz/gen_builtins.py" /tmp/E199-builtins > /dev/null
uptime > "$HERE/uptime_start.txt"
for part in $PARTS; do
  QUIET_CPUS=$CPUS python3 "$HERE/wait_quiet.py"
  case $part in
    synthetic)
      # The 222 builtins and 80 programs of the coverage chart; only rows whose str values are ASCII without NUL,
      # because Tuplex 0.3.6 fails the whole query on any other str value.
      rm -f "$HERE/synthetic-tuplex.jsonl"
      numactl --membind=$NODE taskset -c $CPUS python3 "$BENCH/fuzz/codon_diff.py" --compiler Tuplex --tuplex-python "$PY" \
        --ascii-rows --jobs 4 --work "$WORK" --results "$HERE/synthetic-tuplex.jsonl" \
        /tmp/E199-builtins "$BENCH/fuzz/programs" > "$HERE/synthetic.log" 2>&1 ;;
    udfbench)
      # The 25 scalar UDFs, unchanged and without type annotations, one at a time
      rm -f "$HERE/udfbench-tuplex.jsonl"
      for variant in unchanged stripped; do
        for udf in $(python3 -c "import sys; sys.path.insert(0, '$BENCH/udfbench_numba'); import udfs; print(' '.join(udfs.UDFS))"); do
          rc=0
          out=$(cd "$WORK" && numactl --membind=$NODE taskset -c $CPUS timeout 600 "$PY" "$BENCH/fuzz/tuplex_case.py" udfbench "$udf" $variant) || rc=$?
          [ -n "$out" ] && echo "$out" >> "$HERE/udfbench-tuplex.jsonl" || \
            echo "{\"udf\": \"$udf\", \"variant\": \"$variant\", \"return_code\": $rc}" >> "$HERE/udfbench-tuplex.jsonl"
        done
      done > "$HERE/udfbench.log" 2>&1 ;;
  esac
done
uptime > "$HERE/uptime_end.txt"
rm -f /tmp/tuplex-*.log; rm -rf /tmp/tuplex-strip-*
