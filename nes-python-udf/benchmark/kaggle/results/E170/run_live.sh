#!/bin/bash
# E170: the slices of E168 (30:10:120:1) with each execution of the UDFs, as E166: the live video twice, only the second pass counts, 16 worker threads, recording
# on. INLINE is E168_30_10_120_1. With the other executions, register_slice and combine_slices are scalar UDFs with kaggle_numpy.
# Usage: run_live.sh [SETTING]
cd "$(dirname "$(realpath "$0")")/../.."
traces=/data-ssd/lukas/kaggle-nfl/traces; input=/data-ssd/lukas/kaggle-nfl/m4/stitched_24x2; port=9980; slices=${1:-30:10:120:1}
live() {
    n=E170_$1_${slices//:/_}; mode=$2; shift 2; mkdir -p $traces/$n; port=$((port + 1))
    uv run -q serve_video_live.py $input/stitched.mp4 $port > $traces/$n/server.log 2>&1 & server=$!
    until ss -ltn | grep -q ":$port "; do sleep 0.2; done
    echo "== $n $(date +%T) commit $(git rev-parse --short HEAD)"
    M4_SLICES=$slices M4_VIDEO=tcp://127.0.0.1:$port THREADS=16 timeout 1800 ./run_udf_mode.sh $n $mode stitched_24x2 "$@" \
        --worker.event_trace.enabled=true --worker.event_trace.prefix=$traces/$n/t 2>&1 | tail -1
    [ -s /data-ssd/lukas/kaggle-nfl/m4/m5_$n/nes_stitched_all.csv ] || { echo "no result, stop"; kill $server; exit 1; }
    wait; cat $traces/$n/server.log
}
live oop NUMPY_OOP --worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY --optimizer.udf_process_layout=HYBRID
live ft NUMPY_FREE_THREADED
