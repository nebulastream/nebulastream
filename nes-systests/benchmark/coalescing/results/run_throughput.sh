#!/usr/bin/env bash
# Throughput of MergeUnderLock_large with coalescing off and on, per worker thread count.
# Usage: run_throughput.sh <worktree> <systest binary> <threads> <cpu nodes> <mem nodes> <out dir>
set -euo pipefail
wt=$1 systest=$(realpath "$2") threads=$3 cpus=$4 mems=$5 out=$(realpath -m "$6")
mkdir -p "$out"
cd "$wt"
numactl --cpunodebind="$cpus" --membind="$mems" "$systest" \
  -t nes-systests/benchmark/coalescing/MergeUnderLock_large.test \
  --data /data-ssd/lukas/nes-large-data --workingDir "$out/wd" --sequential --query-timeout 120 \
  -b --benchmark-rounds 3 \
  -- --worker.query_engine.number_of_worker_threads="$threads" \
     --worker.default_query_execution.execution_mode=COMPILER > "$out/systest.log" 2>&1
find "$out/wd" -name BenchmarkResults.json -exec cp {} "$out/" \;
