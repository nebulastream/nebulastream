#!/bin/bash
# E166: evaluates the traces of run_live.sh: analyzer (the second pass only), how late the frames arrived, stalls of the launch thread
# Usage: evaluate.sh [ROUND]
cd "$(dirname "$(realpath "$0")")"
round=${1:-1}; suffix=; [ "$round" = 1 ] || suffix=_r$round
T=/data-ssd/lukas/kaggle-nfl/traces; export VIDEO=/data-ssd/lukas/kaggle-nfl/m4/stitched_24x2/stitched.mp4
for a in "inline|exec P27" "oop|UDF process run P98" "ft|UDF calls P27"; do
    n=${a%%|*}$suffix; t=$T/E166_$n
    /data-ssd/lukas/nes-latency-trace/target/release/latency-trace analyze $t --warmup 190 --label $n --out $t/report > $t/summary.txt 2>&1
    uv run -q ../E165/lateness.py $t/t.*.bin $t/report "${a#*|}" windows_$n.json > lateness_$n.txt
    echo "## $n"; uv run -q ../E165/launch_stalls.py $t/t.*.bin $t/t.*.plan
done > launch_stalls$suffix.txt
