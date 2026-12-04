#!/bin/bash
# E166: the latency of the ensemble query in its steady state. The 24 videos arrive live twice, and only the second pass counts: the first pass has shown
# the models (nearly) all input shapes, see E165. 16 worker threads for all. Recording on.
# Usage: run_live.sh [ROUND]; rounds from 2 on write to names with the suffix _rROUND, and each round starts with another setup.
cd "$(dirname "$(realpath "$0")")/../.."
traces=/data-ssd/lukas/kaggle-nfl/traces; input=/data-ssd/lukas/kaggle-nfl/m4/stitched_24x2; port=9880
live() {
    n=$1; shift; rm -rf $traces/$n; mkdir -p $traces/$n; port=$((port + 1))
    uv run -q serve_video_live.py $input/stitched.mp4 $port > $traces/$n/server.log 2>&1 &
    until ss -ltn | grep -q ":$port "; do sleep 0.2; done
    echo "== $n $(date +%T) commit $(git rev-parse --short HEAD)"
    M4_VIDEO=tcp://127.0.0.1:$port THREADS=16 timeout 1800 ./run_udf_mode.sh $n "$@" --worker.event_trace.enabled=true --worker.event_trace.prefix=$traces/$n/t 2>&1 | tail -1
    echo "   $(tail -2 /data-ssd/lukas/kaggle-nfl/m5/results/samples_$n.csv | head -1)"; wait; cat $traces/$n/server.log
}
round=${1:-1}; suffix=; [ "$round" = 1 ] || suffix=_r$round; port=$((port + 10 * round))
inline() { live E166_inline$suffix INLINE stitched_24x2; }
oop() { live E166_oop$suffix NUMPY_OOP stitched_24x2 --worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY --optimizer.udf_process_layout=HYBRID; }
ft() { live E166_ft$suffix NUMPY_FREE_THREADED stitched_24x2; }
case $((round % 3)) in 1) inline; oop; ft;; 2) oop; ft; inline;; 0) ft; inline; oop;; esac
