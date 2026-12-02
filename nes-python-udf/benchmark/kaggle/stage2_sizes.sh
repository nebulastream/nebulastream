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

# Milestone M4: the stage-2 input size of each frame of several videos (gen_stage2_sizes_test.py), two videos at a time:
# slot 0 on CPUs 16-63 (not on NUMA node 0), slot 1 on CPUs 64-127. Writes OUT_DIR/<video>.csv (frame, h, w).
# Usage: stage2_sizes.sh BUILD_DIR KAGGLE_DIR OUT_DIR GAME_PLAY_VIEW...

set -u
build=$(realpath "$1"); kaggle=$(realpath "$2"); out=$(realpath -m "$3"); shift 3
here=$(dirname "$(realpath "$0")")
repo=$(git -C "$here" rev-parse --show-toplevel)
mkdir -p "$out"

run_one() {
    local slot=$1 video=$2
    [ -s "$out/$video.csv" ] && return 0
    local cpus=$([ "$slot" = 0 ] && echo 16-63 || echo 64-127)
    local dir=$out/$video
    rm -rf "$dir"; mkdir -p "$dir"
    sed -e "s/localhost:8080/localhost:$((8082 + slot))/g" -e "s/localhost:9090/localhost:$((9092 + slot))/g" \
        "$repo/nes-systests/configs/topologies/single-node.yaml" > "$dir/topology.yaml"
    local test
    test=$(python3 "$here/gen_stage2_sizes_test.py" "$kaggle" "${video%_*}" "${video##*_}")
    (cd "$here" && taskset -c "$cpus" "$build/nes-systests/systest/systest" -t "$test" --udf-import-path "$here/udfs" \
        --clusterConfig "$dir/topology.yaml" --workingDir "$dir/work" -- \
        --worker.python_udf.venv="$build/nes-systests/systest/udf-process-venv" \
        --worker.default_query_execution.execution_mode=INTERPRETER \
        --worker.total_memory_in_bytes=34359738368 --worker.query_engine.number_of_worker_threads=32) > "$dir/systest.log" 2>&1
    grep -q "the query failed" "$dir/systest.log" && { echo "$video failed"; return 1; }
    local result
    result=$(find "$dir/work" -name '*.csv' | head -1)
    { echo "frame,h,w"; tail -n +2 "$result" | sort -t, -n -k1 | awk -F, '{printf "%d,%d,%d\n", $1, int($2 / 100000), $2 % 100000}'; } \
        > "$out/$video.csv"
    echo "$video done"
}

videos=("$@")
for slot in 0 1; do
    (for ((i = slot; i < ${#videos[@]}; i += 2)); do run_one "$slot" "${videos[$i]}"; done) &
done
wait
