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

# Milestone M4: where the time of an M4 query goes. Runs one video with run_m4_videos.sh and, from the start of the systest
# process to its end:
# - perf starts and records it (49 samples per second and thread, call stacks by frame pointer): OUT_DIR/perf.data;
# - every second, OUT_DIR/cpu.txt gets the seconds since the start, the CPU seconds the process used so far (user + system),
#   the number of its threads that are running, and its RSS in KiB;
# - every second, OUT_DIR/gpu.txt gets the GPU's utilization and memory (nvidia-smi), if there is one.
# Usage: profile_m4.sh BUILD_DIR KAGGLE_DIR OUT_DIR GAME_PLAY_VIEW   (env as run_m4_videos.sh)

set -u
build=$1 kaggle=$2 out=$(realpath -m "$3") video=$4
here=$(dirname "$(realpath "$0")")
mkdir -p "$out"
# perf starts the systest process, so that it records all its threads from the first instruction on.
M4_WRAP="perf record -F 49 -g -o $out/perf.data --" "$here/run_m4_videos.sh" "$build" "$kaggle" "$out" "$video" > "$out/run.log" 2>&1 &
runner=$!
gpu_sampler=""
if command -v nvidia-smi > /dev/null; then
    nvidia-smi --query-gpu=timestamp,utilization.gpu,memory.used --format=csv,noheader -l 1 > "$out/gpu.txt" 2>&1 &
    gpu_sampler=$!
fi
start=$(date +%s)
pid=""
while [ -z "$pid" ] && kill -0 $runner 2>/dev/null; do
    sleep 0.2
    pid=$(pgrep -f "^[^ ]*systest/systest -t .*M4Pipeline_${video}.test" | head -1)
done
ticks=$(getconf CLK_TCK)
while kill -0 "$pid" 2>/dev/null; do
    cpu=$(awk -v t="$ticks" '{print ($14 + $15) / t}' /proc/$pid/stat 2>/dev/null) || break
    running=$(cat /proc/$pid/task/*/stat 2>/dev/null | awk '$3 == "R"' | wc -l)
    rss=$(awk '/^VmRSS/{print $2}' /proc/$pid/status 2>/dev/null)
    echo "$(($(date +%s) - start)) $cpu $running ${rss:-0}" >> "$out/cpu.txt"
    sleep 1
done
wait $runner
[ -n "$gpu_sampler" ] && kill $gpu_sampler
