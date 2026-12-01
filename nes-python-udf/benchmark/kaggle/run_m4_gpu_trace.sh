#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#    https://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Milestone M4: one traced run of 57594_000923 Sideline with all models on the GPU (compiled, 64 GB, CPUs 64-127), models
# from M4_ONNX_DIR (default: the loop-free mapper, /data-ssd/lukas/kaggle-nfl/m2/onnx-m4-noloop). Writes
# /data-ssd/lukas/kaggle-nfl/m4/NAME: the inference trace, GPU samples (gpu.txt), the submission; prints the wall time, the GPU's
# memory peak and mean utilization, the trace summary, the backend statistics (NES_ONNXRUNTIME_STATS) and whether the rows
# equal those of trace4_noloop. GPU_THREADS sets the threads per model (default 4); other variables (NES_ONNXRUNTIME_*,
# M4_SET_*) pass through. M4_RUN_VIDEO names the video (default 57594_000923_Sideline; stitched_all with M4_STITCHED).
# Usage: run_m4_gpu_trace.sh NAME
set -u
here=$(cd "$(dirname "$0")" && pwd)
build=$here/../../../cmake-build-relwithdebinfo-libstdcxx-none
out=/data-ssd/lukas/kaggle-nfl/m4/$1
threads=${GPU_THREADS:-4}
video=${M4_RUN_VIDEO:-57594_000923_Sideline}
eval "$(cd "$here" && uv run -q ort_gpu_env.py)"
rm -rf "$out" && mkdir -p "$out"
nvidia-smi --query-gpu=timestamp,utilization.gpu,memory.used --format=csv,noheader -l 1 > "$out/gpu.txt" 2>&1 &
sampler=$!
NES_ONNXRUNTIME_STATS=1 NES_INFERENCE_TRACE_DIR=$out/trace M4_ONNX_DIR=${M4_ONNX_DIR:-/data-ssd/lukas/kaggle-nfl/m2/onnx-m4-noloop} \
    M4_CPUS=${M4_CPUS:-64-127} M4_MEMORY_BYTES=${M4_MEMORY_BYTES:-68719476736} \
    M4_SET_DET1="${M4_SET_DET1:-'GPU' AS DEVICE, $threads AS THREADS}" \
    M4_SET_DET2="${M4_SET_DET2:-'GPU' AS DEVICE, $threads AS THREADS}" \
    M4_SET_MAPPER="${M4_SET_MAPPER:-'GPU' AS DEVICE, $threads AS THREADS}" \
    "$here/run_m4_videos.sh" "$build" /data-ssd/lukas/kaggle-nfl "$out" "$video" > "$out/run.log" 2>&1
kill $sampler
cat "$out/$video/time"
grep -c "the query failed" "$out/$video/systest.log"
awk -F, '{gsub(/ %| MiB/,""); if($3>m)m=$3; s+=$2; n++} END{printf "GPU max %d MiB, mean util %.0f%%\n", m, s/n}' "$out/gpu.txt"
(cd "$here" && uv run -q plot_inference_trace.py "$out/trace" "$out/trace.png" "$1") | head -4 | cut -c1-260
grep -h "\[OnnxCuda\]" "$out/$video/systest.log" "$out/run.log" 2>/dev/null
cmp -s <(sort "$out/nes_$video.csv") <(sort /data-ssd/lukas/kaggle-nfl/m4/trace4_noloop/nes_57594_000923_Sideline.csv) \
    && echo "same rows as trace4_noloop" || echo "ROWS DIFFER from trace4_noloop"
