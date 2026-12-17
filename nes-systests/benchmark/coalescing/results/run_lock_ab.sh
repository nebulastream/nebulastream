#!/usr/bin/env bash
# A/B of two systest binaries on MergeUnderLock_profile.test: interleaved runs under perf stat.
# Usage: run_lock_ab.sh <worktree> <out dir> <runs> <name>=<binary>... ; thread placements are fixed below.
# Writes one CSV line per run: variant,threads,run,query_ms,cycles,context_switches.
set -euo pipefail
wt=$1 out=$(realpath -m "$2") runs=$3; shift 3
mkdir -p "$out"
cd "$wt"
echo "variant,threads,run,query_ms,cycles,context_switches" > "$out/ab.csv"
for run in $(seq 1 "$runs"); do
  for placement in "4 0" "16 0,1"; do
    read -r threads nodes <<< "$placement"
    for variant in "$@"; do
      name=${variant%%=*} binary=${variant#*=}
      dir="$out/$name-t$threads-r$run"
      rm -rf "$dir"; mkdir -p "$dir"
      numactl --cpunodebind="$nodes" --membind="$nodes" perf stat -x, -o "$dir/stat.csv" -e cycles,context-switches -- \
        "$binary" -t nes-systests/benchmark/coalescing/MergeUnderLock_profile.test \
        --data /data-ssd/lukas/nes-large-data --workingDir "$dir/wd" --sequential --query-timeout 120 \
        -- --worker.query_engine.number_of_worker_threads="$threads" \
           --worker.default_query_execution.execution_mode=COMPILER > "$dir/systest.log" 2>&1
      ms=$(grep -oE "PASSED in [0-9.]+ ms" "$dir/systest.log" | grep -oE "[0-9.]+" || echo NA)
      cycles=$(awk -F, '$3 ~ /cycles/ {print $1}' "$dir/stat.csv")
      cs=$(awk -F, '$3 ~ /context-switches/ {print $1}' "$dir/stat.csv")
      echo "$name,$threads,$run,$ms,$cycles,$cs" | tee -a "$out/ab.csv"
      rm -rf "$dir/wd"
    done
  done
done
