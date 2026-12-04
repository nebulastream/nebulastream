#!/bin/bash
# E170: analyzer and latency per window for runs of run_quiet.sh. Usage: evaluate.sh NAME@SETTING ...   (as the arguments of ../E167/compare.py)
cd "$(dirname "$(realpath "$0")")"
export VIDEO=/data-ssd/lukas/kaggle-nfl/m4/stitched_24x2/stitched.mp4
for run in "$@"; do
    n=${run/@/_}; n=${n//:/_}; t=/data-ssd/lukas/kaggle-nfl/traces/E170_$n
    /data-ssd/lukas/nes-latency-trace/target/release/latency-trace analyze $t --warmup 190 --label $n --out $t/report > $t/summary.txt 2>&1 || { echo "analyzer failed for $n"; tail -3 $t/summary.txt; }
    uv run -q ../E165/lateness.py $t/t.*.bin $t/report "exec P27" windows_$n.json > lateness_$n.txt
done
uv run -q ../E167/compare.py "$@" | tee compare.txt
