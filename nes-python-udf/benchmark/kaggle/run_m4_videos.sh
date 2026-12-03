#!/bin/bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Milestone M4: runs the M4 query (gen_m4_test.py) for several videos and writes one submission per video.
# Each video runs in its own systest process on one CPU socket (taskset), with 32 worker threads and its own ports,
# so two videos run at the same time. Writes OUT_DIR/<GAME_PLAY>_<VIEW>/ (systest working directory, log, time) and
# OUT_DIR/nes_<GAME_PLAY>_<VIEW>.csv. Skips videos whose submission exists. M4_MEMORY_BYTES sets the worker's memory
# budget (default 32 GB). M4_CPUS sets the CPUs of slot 0 (default 0-63), M4_THREADS the worker threads (default 32).
# M4_EXTRA holds more systest options, e.g. --optimizer.inference_threads=32. M4_WRAP is a command line that runs systest,
# e.g. "perf record -o FILE --" (with OUT_DIR as the working directory of a relative FILE). M4_EXECUTION_MODE is COMPILER (default;
# for every measurement) or INTERPRETER (only for correctness checks).
# M4_VENV is the Python environment of the UDFs that are not INLINE (default: the one of the systests, without numpy and scipy).
# M4_SYSTEST is the systest executable (default: the one of BUILD_DIR; build_free_threaded.sh makes another one).
# M4_SAMPLES=FILE writes progress, CPU and memory once per second (sample_udf_run.py).
# Usage: run_m4_videos.sh BUILD_DIR KAGGLE_DIR OUT_DIR GAME_PLAY_VIEW...   (e.g. 57583_000082_Endzone)

set -u
build=$(realpath "$1"); kaggle=$(realpath "$2"); out=$(realpath -m "$3"); shift 3
here=$(dirname "$(realpath "$0")")
repo=$(git -C "$here" rev-parse --show-toplevel)
mkdir -p "$out"

run_one() {
    local slot=$1 video=$2
    local game_play=${video%_*} view=${video##*_}
    local dir=$out/$video
    [ -s "$out/nes_$video.csv" ] && return 0
    rm -rf "$dir"; mkdir -p "$dir"
    local cpus=$([ "$slot" = 0 ] && echo "${M4_CPUS:-0-63}" || echo 64-127)
    sed -e "s/localhost:8080/localhost:$((8080 + slot))/g" -e "s/localhost:9090/localhost:$((9090 + slot))/g" \
        "$repo/nes-systests/configs/topologies/single-node.yaml" > "$dir/topology.yaml"
    local test
    test=$(python3 "$here/gen_m4_test.py" "$kaggle" "$game_play" "$view")
    [ -n "${M4_SAMPLES:-}" ] && python3 "$here/sample_udf_run.py" "$dir" "$M4_SAMPLES" &
    local start=$(date +%s.%N)
    (cd "$here" && taskset -c "$cpus" ${M4_WRAP:-} "${M4_SYSTEST:-$build/nes-systests/systest/systest}" -t "$test" --udf-import-path "$here/udfs" \
        --query-timeout 3600 --clusterConfig "$dir/topology.yaml" --workingDir "$dir/work" -- \
        --worker.python_udf.venv="${M4_VENV:-$build/nes-systests/systest/udf-process-venv}" \
        --worker.default_query_execution.execution_mode="${M4_EXECUTION_MODE:-COMPILER}" \
        --worker.total_memory_in_bytes="${M4_MEMORY_BYTES:-34359738368}" --worker.query_engine.number_of_worker_threads="${M4_THREADS:-32}" \
        ${M4_EXTRA:-}) > "$dir/systest.log" 2>&1
    local status=$?
    echo "$video exit $status wall $(echo "$(date +%s.%N) - $start" | bc) cpus $cpus" | tee "$dir/time"
    # systest exits with 16 when the result differs from the placeholder, and also when the query fails.
    { [ "$status" = 0 ] || [ "$status" = 16 ]; } && ! grep -q "the query failed" "$dir/systest.log" || return 1
    local result
    result=$(find "$dir/work" -name '*.csv' | head -1)
    [ -n "$result" ] && python3 "$here/m4_submission.py" "$result" "$game_play" "$view" "$out/nes_$video.csv"
}

# Two slots: slot 0 takes the even-numbered videos, slot 1 the odd-numbered ones.
videos=("$@")
for slot in 0 1; do
    (for ((i = slot; i < ${#videos[@]}; i += 2)); do run_one "$slot" "${videos[$i]}"; done) &
done
wait
