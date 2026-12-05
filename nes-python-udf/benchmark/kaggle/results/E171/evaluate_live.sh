#!/bin/bash
# E171: latency of the live runs (analyzer, then how late the frames came, then steady.py). Usage: evaluate_live.sh
cd "$(dirname "$(realpath "$0")")"
T=/data-ssd/lukas/kaggle-nfl/traces; export VIDEO=/data-ssd/lukas/kaggle-nfl/m4/stitched_24x2/stitched.mp4
for a in "l_original|exec P27" "l_inline|exec P27" "l_oop|UDF process run P98" "l_ft|UDF calls P27"; do
    for r in 1 2; do
        n=${a%%|*}_r$r; t=$T/E171_$n
        [ -s $t/report/analysis.json ] || /data-ssd/lukas/nes-latency-trace/target/release/latency-trace analyze $t --warmup 190 --label $n --out $t/report > $t/summary.txt 2>&1
        uv run -q ../E165/lateness.py $t/t.*.bin $t/report "${a#*|}" windows_$n.json > lateness_$n.txt
    done
done
uv run -q steady.py $T 1 2 | tee steady.txt
