#!/bin/bash
# E165: latency trace of the ensemble query. Recording off and on per UDF execution; the traces go to /data-ssd/lukas/kaggle-nfl/traces/NAME
cd "$(dirname "$(realpath "$0")")/../.."
traces=/data-ssd/lukas/kaggle-nfl/traces
run() { n=$1; shift; echo "== $n $(date +%T) load $(cut -d' ' -f1 /proc/loadavg)"; timeout 1800 ./run_udf_mode.sh $n "$@" 2>&1 | tail -1; echo "   $(tail -2 /data-ssd/lukas/kaggle-nfl/m5/results/samples_$n.csv | head -1)"; }
traced() { n=$1; rm -rf $traces/$n; mkdir -p $traces/$n; run "$@" --worker.event_trace.enabled=true --worker.event_trace.prefix=$traces/$n/t; du -sh $traces/$n; }
SHM="--worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY --optimizer.udf_process_layout=HYBRID"
THREADS=16 run E165_inline_off INLINE stitched_24
THREADS=16 traced E165_inline_on INLINE stitched_24
THREADS=16 run E165_oop_off NUMPY_OOP stitched_24 $SHM
THREADS=16 traced E165_oop_on NUMPY_OOP stitched_24 $SHM
THREADS=16 traced E165_ft_on NUMPY_FREE_THREADED stitched_24
