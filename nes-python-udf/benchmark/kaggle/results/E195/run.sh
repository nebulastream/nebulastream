#!/bin/bash
# E195: Codon's own timers per IR pass (NES_CODON_DEBUG=t) for the 7-UDF order of E190, memory bound to node 1 (no NUMA
# hint faults), CPUs 16-19, 3 processes. Build and test file of the shared checkout (binary 3e6dbee1f7), compile cache off.
B=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/cmake-build-relwithdebinfo-libstdcxx-none
K=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/nes-python-udf/benchmark/kaggle
D=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/codon-memory-setup/nes-python-udf/benchmark/kaggle/results/E195
for run in 1 2 3; do
  S=$(mktemp -d /tmp/e195-XXXX)
  ( cd $B && NES_CODON_DEBUG=t XDG_CACHE_HOME=$S/cache numactl --membind=1 taskset -c 16-19 $B/nes-systests/systest/systest \
      -t $K/results/E190/chart_order.test --workingDir $S/work --udf-import-path $K/cases/compile --udf-import-path $K/udfs -- \
      --worker.python_udf.compile_cache=false --worker.python_udf.compile_stats_path=$D/stats_$run.jsonl > $D/out_$run.txt 2>&1 )
  echo "run $run exit $? $(grep -c '\[T\]' $D/out_$run.txt) timer lines"
  rm -rf $S
done
