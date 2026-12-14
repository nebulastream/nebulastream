#!/bin/bash
# E196 probe: which functions Codon emits for each cell of the 7-UDF order (E190 chart_order), and which of them the
# base defines already. Own build of this worktree, compile cache off, memory bound to node 1, CPUs 16-19, one process.
set -u
W=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/codon-memory-setup
B=$W/cmake-build-relwithdebinfo-libstdcxx-none
K=$W/nes-python-udf/benchmark/kaggle
D=$K/results/E196
S=$(mktemp -d /tmp/e196-XXXX)
rm -f $D/probe.jsonl
( cd $B && NES_CODON_REEMIT_PROBE=$D/probe.jsonl XDG_CACHE_HOME=$S/cache numactl --membind=1 taskset -c 16-19 \
    $B/nes-systests/systest/systest -t $K/results/E190/chart_order.test --workingDir $S/work \
    --udf-import-path $K/cases/compile --udf-import-path $K/udfs -- --worker.python_udf.compile_cache=false \
    --worker.python_udf.compile_stats_path=$D/probe_stats.jsonl > $D/probe_out.txt 2>&1 )
echo "exit $? compiles $(wc -l < $D/probe.jsonl)"
rm -rf $S
