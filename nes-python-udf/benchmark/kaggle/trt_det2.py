# /// script
# requires-python = "==3.12.*"
# dependencies = ["onnxruntime-gpu[cuda,cudnn]==1.22.0", "tensorrt-cu12-libs==10.9.0.34", "numpy"]
# ///
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#    https://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Milestone M4: det2 on ONNX Runtime's TensorRT provider (TensorRT 10.9 from pip) against the CUDA provider. One
optimization profile covers all stage-2 sizes of the 20 videos (flat image 1x(h*w*3)); engines are cached in CACHE_DIR.
Runs the first FRAMES stage-2 sizes of a video in frame order and prints the time of runs at an unchanged and at a
changed size, the session creation time (engine build or load), and the largest output difference to the CUDA provider
on the same inputs. PRECISION: fp32 (TF32 allowed, as TensorRT's default) or fp16.
Usage: uv run trt_det2.py DET2.onnx SIZES.csv CACHE_DIR fp32|fp16 [FRAMES]"""

import csv
import ctypes
import os
import sys
import time

import numpy as np
import tensorrt_libs

for library in ("libnvinfer.so.10", "libnvinfer_plugin.so.10", "libnvonnxparser.so.10"):
    ctypes.CDLL(os.path.join(os.path.dirname(tensorrt_libs.__file__), library), mode=ctypes.RTLD_GLOBAL)
import onnxruntime as ort  # noqa: E402

ort.preload_dlls()
ort.set_default_logger_severity(3)
model, sizes_csv, cache, precision = sys.argv[1:5]
frames = int(sys.argv[5]) if len(sys.argv) > 5 else 120
sizes = [(int(r[1]), int(r[2])) for r in csv.reader(open(sizes_csv)) if r and r[0].isdigit()][:frames]
MIN, OPT, MAX = (192, 320), (1600, 2880), (2240, 3968)
profile = lambda hw: f"image:1x{hw[0] * hw[1] * 3},hw:{hw[0]}x{hw[1]}"  # noqa: E731  (shape tensor hw: its values)
trt = {"trt_engine_cache_enable": "True", "trt_engine_cache_path": cache, "trt_timing_cache_enable": "True",
       "trt_timing_cache_path": cache, "trt_fp16_enable": str(precision == "fp16"),
       "trt_profile_min_shapes": profile(MIN), "trt_profile_opt_shapes": profile(OPT), "trt_profile_max_shapes": profile(MAX),
       "trt_max_workspace_size": str(8 << 30)}
cuda = {"cudnn_conv_algo_search": "HEURISTIC", "arena_extend_strategy": "kSameAsRequested"}
os.makedirs(cache, exist_ok=True)
start = time.perf_counter()
session = ort.InferenceSession(model, providers=[("TensorrtExecutionProvider", trt), ("CUDAExecutionProvider", cuda)])
print(f"{len(sizes)} frames, {len(set(sizes))} distinct sizes; TensorRT {precision} session created in "
      f"{time.perf_counter() - start:.1f} s", flush=True)
reference = ort.InferenceSession(model, providers=[("CUDAExecutionProvider", cuda)])
rng = np.random.default_rng(0)
same, changed, previous, diffs = [], [], None, []
for index, (h, w) in enumerate(sizes):
    feed = {"image": rng.random((1, h * w * 3), dtype=np.float32), "hw": np.array([h, w], np.int32)}
    begin = time.perf_counter()
    outputs = session.run(None, feed)
    elapsed = (time.perf_counter() - begin) * 1000
    if index < 3 or elapsed > 2000:
        print(f"  frame {index} {h}x{w}: {elapsed:.0f} ms", flush=True)
    (same if (h, w) == previous else changed).append(elapsed)
    previous = (h, w)
    if index % 20 == 0:
        expected = reference.run(None, feed)
        diffs.append(max(float(np.max(np.abs(a - b))) for a, b in zip(outputs, expected)))
print(f"TensorRT {precision}: same size {np.median(same):.1f} ms median ({len(same)} runs), changed size "
      f"{np.median(changed):.1f} ms median ({len(changed)} runs); largest output difference to the CUDA provider "
      f"{max(diffs):.2e}", flush=True)
