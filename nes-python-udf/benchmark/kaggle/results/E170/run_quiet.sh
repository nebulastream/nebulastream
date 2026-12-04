#!/bin/bash
# E170: the live runs on a machine that other sessions also use. Each run starts when the other processes have used less than 3 CPUs for a minute, and is repeated
# (at most 4 times) when they used more than 4 on average or more than 20 for half a minute while it ran. ../machine_load.py must write LOAD.
# Usage: run_quiet.sh "NAME MODE THREADS SETTING" ...   (MODE inline, oop, ft; SETTING S:W:N:H or C:W)
cd "$(dirname "$(realpath "$0")")/../.."
LOAD=/data-ssd/lukas/kaggle-nfl/m5/results/machine_load.csv; traces=/data-ssd/lukas/kaggle-nfl/traces; input=/data-ssd/lukas/kaggle-nfl/m4/stitched_24x2; port=$((10000 + RANDOM % 5000))
foreign() { tail -n "$1" $LOAD | awk -F, '{s += $4; if ($4 > 20) h++} END {printf "%.1f %d\n", s / NR, h}'; }
wait_quiet() { until read -r mean high < <(foreign 12) && awk -v m=$mean 'BEGIN {exit !(m < 3)}'; do sleep 10; done; }
for run in "$@"; do
    read -r name mode threads setting <<< "$run"
    for attempt in 1 2 3 4; do
        wait_quiet; n=E170_${name}_${setting//:/_}; dir=$traces/$n; [ -d "$dir" ] && mv "$dir" "${dir}_disturbed_$(date +%H%M)"; mkdir -p "$dir"; port=$((port + 1))
        if [ "${setting//[^:]/}" = ::: ]; then export M4_SLICES=$setting; unset M4_STEPS_WINDOW; else export M4_STEPS_WINDOW=$setting; unset M4_SLICES; fi
        case $mode in
        inline) args="INLINE stitched_24x2" ;;
        oop) args="NUMPY_OOP stitched_24x2 --worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY --optimizer.udf_process_layout=HYBRID" ;;
        ft) args="NUMPY_FREE_THREADED stitched_24x2" ;;
        esac
        uv run -q serve_video_live.py $input/stitched.mp4 $port > "$dir/server.log" 2>&1 & server=$!
        until ss -ltn | grep -q ":$port "; do sleep 0.2; done
        begin=$(wc -l < $LOAD); echo "== $n $(date +%T) attempt $attempt commit $(git rev-parse --short HEAD) threads $threads"
        M4_VIDEO=tcp://127.0.0.1:$port THREADS=$threads timeout 1800 ./run_udf_mode.sh $n $args --worker.event_trace.enabled=true --worker.event_trace.prefix=$dir/t 2>&1 | tail -1
        [ -s /data-ssd/lukas/kaggle-nfl/m4/m5_$n/nes_stitched_all.csv ] || { echo "   no result"; kill $server 2> /dev/null; break; }
        wait $server; cat "$dir/server.log"
        read -r mean high < <(foreign $(($(wc -l < $LOAD) - begin))); echo "   other processes: $mean CPUs on average, over 20 CPUs for $((high * 5)) s"
        awk -v m=$mean -v h=$high 'BEGIN {exit !(m <= 4 && h < 6)}' && { echo "   ok"; break; } || echo "   disturbed"
    done
done
