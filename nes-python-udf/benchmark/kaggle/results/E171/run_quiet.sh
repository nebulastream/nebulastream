#!/bin/bash
# E171: the query before the rewrite (steps 3-5 as one INLINE aggregate, assign_ensemble) against the rewritten query (collect_window + the scalar UDF
# assign_window) with each execution of the UDFs, in 120:30 windows. Like E170/run_quiet.sh: each run starts on a quiet machine and is repeated (at most 4 times)
# when other processes used more than 4 CPUs on average or more than 20 for half a minute. ../machine_load.py must write LOAD.
# KIND live: the live video twice at 59.94 frames/s (stitched_24x2), event trace on, as E166/E170. KIND batch: the 24 videos as fast as possible (stitched_24), as E156.
# Usage: run_quiet.sh "NAME KIND MODE THREADS" ...   (MODE original, inline, oop, ft)
cd "$(dirname "$(realpath "$0")")/../.."
LOAD=/data-ssd/lukas/kaggle-nfl/m5/results/machine_load.csv; traces=/data-ssd/lukas/kaggle-nfl/traces; port=$((10000 + RANDOM % 5000))
export M4_STEPS_WINDOW=120:30; unset M4_SLICES
foreign() { tail -n "$1" $LOAD | awk -F, '{s += $4; if ($4 > 20) h++} END {printf "%.1f %d\n", s / NR, h}'; }
wait_quiet() { until read -r mean high < <(foreign 12) && awk -v m=$mean 'BEGIN {exit !(m < 3)}'; do sleep 10; done; }
for run in "$@"; do
    read -r name kind mode threads <<< "$run"
    case $mode in
    original) args="ORIGINAL" ;;
    inline) args="INLINE" ;;
    oop) args="NUMPY_OOP --worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY --optimizer.udf_process_layout=HYBRID" ;;
    ft) args="NUMPY_FREE_THREADED" ;;
    esac
    read -r first rest <<< "$args"
    for attempt in 1 2 3 4; do
        wait_quiet; n=E171_$name; dir=$traces/$n; [ -d "$dir" ] && mv "$dir" "${dir}_disturbed_$(date +%H%M)"; mkdir -p "$dir"
        begin=$(wc -l < $LOAD); echo "== $n $kind $(date +%T) attempt $attempt commit $(git rev-parse --short HEAD) threads $threads"
        if [ $kind = live ]; then
            port=$((port + 1)); input=/data-ssd/lukas/kaggle-nfl/m4/stitched_24x2
            uv run -q serve_video_live.py $input/stitched.mp4 $port > "$dir/server.log" 2>&1 & server=$!
            until ss -ltn | grep -q ":$port "; do sleep 0.2; done
            M4_VIDEO=tcp://127.0.0.1:$port THREADS=$threads timeout 1800 ./run_udf_mode.sh $n $first stitched_24x2 $rest \
                --worker.event_trace.enabled=true --worker.event_trace.prefix=$dir/t 2>&1 | tail -1
        else
            THREADS=$threads timeout 1800 ./run_udf_mode.sh $n $first stitched_24 $rest 2>&1 | tail -1
        fi
        [ -s /data-ssd/lukas/kaggle-nfl/m4/m5_$n/nes_stitched_all.csv ] || { echo "   no result"; [ $kind = live ] && kill $server 2> /dev/null; break; }
        [ $kind = live ] && { wait $server; cat "$dir/server.log"; }
        read -r mean high < <(foreign $(($(wc -l < $LOAD) - begin))); echo "   other processes: $mean CPUs on average, over 20 CPUs for $((high * 5)) s"
        awk -v m=$mean -v h=$high 'BEGIN {exit !(m <= 4 && h < 6)}' && { echo "   ok"; break; } || echo "   disturbed"
    done
done
