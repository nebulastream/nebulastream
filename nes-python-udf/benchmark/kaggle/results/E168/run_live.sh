#!/bin/bash
# E168: the tracking UDF in two levels of windows. Slices of S frames with W warm-up frames do the registration on different worker threads, and windows of N
# frames that advance by S run the tracker and the vote; H slices after the one that gives rows. The live video of E166, INLINE, 16 worker threads.
# Usage: run_live.sh S:W:N:H [S:W:N:H ...]
cd "$(dirname "$(realpath "$0")")/../.."
traces=/data-ssd/lukas/kaggle-nfl/traces; input=/data-ssd/lukas/kaggle-nfl/m4/stitched_24x2; port=9960
for slices in "$@"; do
    n=E168_${slices//:/_}; rm -rf $traces/$n; mkdir -p $traces/$n; port=$((port + 1))
    uv run -q serve_video_live.py $input/stitched.mp4 $port > $traces/$n/server.log 2>&1 & server=$!
    until ss -ltn | grep -q ":$port "; do sleep 0.2; done
    echo "== $n $(date +%T) commit $(git rev-parse --short HEAD)"
    M4_SLICES=$slices M4_VIDEO=tcp://127.0.0.1:$port THREADS=16 timeout 1800 ./run_udf_mode.sh $n INLINE stitched_24x2 \
        --worker.event_trace.enabled=true --worker.event_trace.prefix=$traces/$n/t 2>&1 | tail -1
    [ -s /data-ssd/lukas/kaggle-nfl/m4/m5_$n/nes_stitched_all.csv ] || { echo "no result, stop"; kill $server; exit 1; }
    wait; cat $traces/$n/server.log
done
