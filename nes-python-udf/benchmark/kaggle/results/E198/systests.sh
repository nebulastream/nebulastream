#!/bin/bash
# E198 correctness: UDF systests (nes-systests/udf and the PythonUDF*.test files) with the filter on and off, interpreter mode.
set -u
W=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/codon-memory-setup
B=$W/cmake-build-relwithdebinfo-libstdcxx-none
V=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/cmake-build-relwithdebinfo-libstdcxx-none/nes-systests/systest/udf-process-venv
D=$W/nes-python-udf/benchmark/kaggle/results/E198
for v in on off; do
  S=$(mktemp -d /tmp/e196t-XXXX)
  envs=(); [ $v = off ] && envs=(NES_CODON_EMIT_ALL=1)
  for t in $W/nes-systests/udf $W/nes-systests/function/PythonUDF*.test; do
    ( cd $B && env XDG_CACHE_HOME=$S/cache "${envs[@]}" taskset -c 16-23 $B/nes-systests/systest/systest -t $t --workingDir $S/work -- \
        --worker.default_query_execution.execution_mode=INTERPRETER --worker.python_udf.venv=$V ) > $S/out.txt 2>&1
    echo "$v $(basename $t) exit=$? $(grep -E 'queries passed' $S/out.txt | tail -1)"
    grep -E "FAILED" $S/out.txt | sed "s/^/  $v /" | cut -c1-160
  done
  rm -rf $S
done
