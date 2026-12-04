#!/bin/bash
# E167: analyzer and latency per window for runs of run_live.sh. Usage: evaluate.sh C:W [C:W ...]
cd "$(dirname "$(realpath "$0")")"
export VIDEO=/data-ssd/lukas/kaggle-nfl/m4/stitched_24x2/stitched.mp4
for window in "$@"; do
    n=${window/:/_}; t=/data-ssd/lukas/kaggle-nfl/traces/E167_$n
    /data-ssd/lukas/nes-latency-trace/target/release/latency-trace analyze $t --warmup 190 --label $n --out $t/report > $t/summary.txt 2>&1 || { echo "analyzer failed for $n"; tail -3 $t/summary.txt; }
    uv run -q ../E165/lateness.py $t/t.*.bin $t/report "exec P27" windows_$n.json > lateness_$n.txt
done
uv run -q compare.py 120:30 "$@" | tee compare.txt
