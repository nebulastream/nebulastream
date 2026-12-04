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

# Milestone M5: the ensemble (gen_m4_test.py with M5_MODELS) on the GPUs over the stitched training videos, with steps 3-5 in 120:30
# windows (M4_STEPS_WINDOW=C:W changes them) and 3 calls per model at the same time. The first run builds the TensorRT engines (minutes per model), later runs take them
# from NES's model cache. Writes /data-ssd/lukas/kaggle-nfl/m4/m5_NAME (log, time, submission) and appends
# "NAME MODELS score unweighted wall_seconds" to /data-ssd/lukas/kaggle-nfl/m5/results/runs.txt.
# INPUT is a directory of stitch_inputs.py (default: all 120 videos once, /data-ssd/lukas/kaggle-nfl/m4/stitched_all1).
# Usage: run_m5_ensemble.sh NAME [MODELS] [INPUT]   (e.g. run_m5_ensemble.sh test v2s,v2m)
set -u
here=$(cd "$(dirname "$0")" && pwd)
kaggle=/data-ssd/lukas/kaggle-nfl
name=$1; models=${2:-v2s,v2m}; input=${3:-$kaggle/m4/stitched_all1}
out=$kaggle/m4/m5_$name
eval "$(cd "$here" && uv run -q tensorrt_env.py)"
rm -rf "$out" && mkdir -p "$out"
# The frames are large unpooled buffers: glibc must not map and unmap memory for each of them.
export MALLOC_MMAP_MAX_=0 MALLOC_TRIM_THRESHOLD_=68719476736 MALLOC_TOP_PAD_=1073741824
M5_MODELS=$models M4_GPU=3 M4_STITCHED=$input M4_STEPS_WINDOW=${M4_STEPS_WINDOW:-120:30} M4_CPUS=${M4_CPUS:-64-127} M4_MEMORY_BYTES=${M4_MEMORY_BYTES:-68719476736} \
    M4_EXTRA="--worker.unpooled_memory_fraction=0.9 ${M4_EXTRA:-}" \
    "$here/run_m4_videos.sh" "$here/../../../cmake-build-relwithdebinfo-libstdcxx-none" "$kaggle" "$out" stitched_all | tee "$out/run.log"
wall=$(awk '{for(i=1;i<=NF;i++) if($i=="wall") print $(i+1)}' "$out/stitched_all/time")
[ -s "$out/nes_stitched_all.csv" ] || { echo "no submission, see $out/stitched_all/systest.log"; exit 1; }
score=$(cd "$here" && uv run -q score_submission.py $kaggle/scorer/nfl-helmet-assignment-getting-started-guide.ipynb \
    $kaggle/competition/train_labels.csv "$out/nes_stitched_all.csv" 2>&1 | tail -1)
echo "$name $models $(echo "$score" | awk '{print $6, $9}') $wall" | tee -a $kaggle/m5/results/runs.txt
