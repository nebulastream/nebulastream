#!/bin/bash
# E165, second part: the video arrives live at its own 59.94 frames/s, so the latency is the one of a live stream. Recording on.
cd "$(dirname "$(realpath "$0")")/../.."
traces=/data-ssd/lukas/kaggle-nfl/traces; port=9870
live() {
    n=$1; shift; rm -rf $traces/$n; mkdir -p $traces/$n; port=$((port + 1))
    uv run -q serve_video_live.py /data-ssd/lukas/kaggle-nfl/m4/stitched_24/stitched.mp4 $port > $traces/$n/server.log 2>&1 &
    until ss -ltn | grep -q ":$port "; do sleep 0.2; done
    echo "== $n $(date +%T)"
    M4_VIDEO=tcp://127.0.0.1:$port timeout 1800 ./run_udf_mode.sh $n "$@" --worker.event_trace.enabled=true --worker.event_trace.prefix=$traces/$n/t 2>&1 | tail -1
    echo "   $(tail -2 /data-ssd/lukas/kaggle-nfl/m5/results/samples_$n.csv | head -1)"; wait; cat $traces/$n/server.log
}
SHM="--worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY --optimizer.udf_process_layout=HYBRID"
THREADS=${T_INLINE:-8} live E165_live_inline INLINE stitched_24
THREADS=${T_OOP:-16} live E165_live_oop NUMPY_OOP stitched_24 $SHM
THREADS=${T_FT:-16} live E165_live_ft NUMPY_FREE_THREADED stitched_24
