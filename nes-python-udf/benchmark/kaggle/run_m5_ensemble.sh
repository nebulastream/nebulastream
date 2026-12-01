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

# Milestone M5: the ensemble over all 120 training videos (stitched once, M4_STITCHED), one run per detector set, three GPUs,
# TensorRT FP16, steps 3-5 in 120:30 windows (the settings of the M4 long run). Each set (comma-separated, e.g. v2s,v2m)
# writes /data-ssd/lukas/kaggle-nfl/m4/m5_<SET with + for ,>/ and appends "SET score unweighted wall_seconds" to
# /data-ssd/lukas/kaggle-nfl/m5/results/ensemble_scores.txt.
# M5_STITCHED replaces the input (another stitch_inputs.py directory), M5_PREFIX prefixes the run names, M5_SET_MAPPER replaces
# the mapper's options.
# Usage: run_m5_ensemble.sh SET [SET ...]
set -u
here=$(cd "$(dirname "$0")" && pwd)
# The sessions of a model go to the GPUs in turn: 3 sessions use all three GPUs. M5_SET replaces the model options.
S="${M5_SET:-'GPU' AS DEVICE, 3 AS THREADS, 3 AS SESSIONS}"
for set in "$@"; do
    name=m5_${M5_PREFIX:-}${set//,/+}
    M5_MODELS=$set M4_STITCHED=${M5_STITCHED:-/data-ssd/lukas/kaggle-nfl/m4/stitched_all1} M4_RUN_VIDEO=stitched_all M4_STEPS_WINDOW=120:30 \
        NES_ONNXRUNTIME_DEVICES=${NES_ONNXRUNTIME_DEVICES:-0,1,2} M4_EXTRA="--worker.unpooled_memory_fraction=0.9" M4_MEMORY_BYTES=68719476736 \
        M4_DET2_RESIZE=1 MALLOC_MMAP_MAX_=0 MALLOC_TRIM_THRESHOLD_=68719476736 MALLOC_TOP_PAD_=1073741824 \
        NES_ONNXRUNTIME_ARENA_SHRINK=0 NES_TENSORRT_FP16=1 NES_ONNXRUNTIME_TENSORRT=1 \
        NES_TENSORRT_CACHE=/data-ssd/lukas/kaggle-nfl/m5/trt-cache-nes M4_ONNX_DIR=${M4_ONNX_DIR:-/data-ssd/lukas/kaggle-nfl/m5/onnx-m5} \
        M4_SET_DET1="$S" M4_SET_DET2="$S" M4_SET_MAPPER="${M5_SET_MAPPER:-$S}" \
        "$here/run_m4_gpu_trace.sh" "$name" > "/data-ssd/lukas/kaggle-nfl/m4/${name}_runner.txt" 2>&1
    wall=$(awk '{for(i=1;i<=NF;i++) if($i=="wall") print $(i+1)}' "/data-ssd/lukas/kaggle-nfl/m4/$name/stitched_all/time")
    score=$(cd "$here" && uv run -q score_submission.py /data-ssd/lukas/kaggle-nfl/scorer/nfl-helmet-assignment-getting-started-guide.ipynb \
        /data-ssd/lukas/kaggle-nfl/competition/train_labels.csv "/data-ssd/lukas/kaggle-nfl/m4/$name/nes_stitched_all.csv" 2>&1 | tail -1)
    echo "$set $(echo "$score" | awk '{print $6, $9}') $wall" >> /data-ssd/lukas/kaggle-nfl/m5/results/ensemble_scores.txt
done
