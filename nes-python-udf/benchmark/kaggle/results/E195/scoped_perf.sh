#!/bin/bash
# E195 scoped profile: perf records only inside codon::ir::transform::PassManager::run (gdb breakpoints switch it on
# and off via perf's control FIFO, scope.py). Same order and setup as run.sh. Usage: scoped_perf.sh OUTDIR
T=$1; mkfifo $T/ctl $T/ack 2>/dev/null
B=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/cmake-build-relwithdebinfo-libstdcxx-none; K=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/nes-python-udf/benchmark/kaggle; D=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/codon-memory-setup/nes-python-udf/benchmark/kaggle/results/E195
cd $B && PERF_CTL=$T/ctl PERF_ACK=$T/ack SCOPE_LOG=$T/scope.log XDG_CACHE_HOME=$T/cache \
  perf record -k CLOCK_MONOTONIC -F ${FREQ:-4000} -m 1024 ${CALLGRAPH:--g} -D -1 --control fifo:$T/ctl,$T/ack -o $T/pf.data -- \
  numactl --membind=1 taskset -c 16-19 gdb -q -batch -x $D/scope.py --args $B/nes-systests/systest/systest \
  -t $K/results/E190/chart_order.test --workingDir $T/work --udf-import-path $K/cases/compile --udf-import-path $K/udfs -- \
  --worker.python_udf.compile_cache=false --worker.python_udf.compile_stats_path=$T/stats.jsonl > $T/out.txt 2>&1
echo "exit $?"
