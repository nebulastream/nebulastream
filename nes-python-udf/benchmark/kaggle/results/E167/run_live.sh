#!/bin/bash
# E167: shorter windows for the tracking UDF. The live video of E166 (24 videos twice, only the second pass counts), INLINE, 16 worker threads. A window
# keeps its last C frames and warms up with the W frames before them; the windows run on different worker threads. 120:30 is E166_inline.
# Usage: run_live.sh C:W [C:W ...]
cd "$(dirname "$(realpath "$0")")/../.."
traces=/data-ssd/lukas/kaggle-nfl/traces; input=/data-ssd/lukas/kaggle-nfl/m4/stitched_24x2; port=9940
for window in "$@"; do
    n=E167_${window/:/_}; rm -rf $traces/$n; mkdir -p $traces/$n; port=$((port + 1))
    uv run -q serve_video_live.py $input/stitched.mp4 $port > $traces/$n/server.log 2>&1 &
    until ss -ltn | grep -q ":$port "; do sleep 0.2; done
    echo "== $n $(date +%T) commit $(git rev-parse --short HEAD)"
    M4_STEPS_WINDOW=$window M4_VIDEO=tcp://127.0.0.1:$port THREADS=16 timeout 1800 ./run_udf_mode.sh $n INLINE stitched_24x2 \
        --worker.event_trace.enabled=true --worker.event_trace.prefix=$traces/$n/t 2>&1 | tail -1
    wait; cat $traces/$n/server.log
done
