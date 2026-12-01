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

"""Milestone M5: a batched stage-2 detector (export_det2_resize.py with DET2_BATCH=1) on TensorRT FP16 through ONNX Runtime
1.22.0, one engine for batch 1-MAX_BATCH (optimized for OPT_BATCH). For each size (Sideline 1600x2880, Endzone 768x1408)
and batch size: time per run and frames per second (one thread, inputs in host memory, warm), and the largest difference
of frame 0's outputs in the batch to its outputs alone. Prints result,MODEL,H,W,BATCH,MS_PER_RUN,FRAMES_PER_SECOND.
Usage: uv run m5_det2_batch.py MODEL_NAME DET2.onnx CACHE_DIR [MAX_BATCH] [OPT_BATCH] [SECONDS]"""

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
name, path, cache = sys.argv[1:4]
max_batch = int(sys.argv[4]) if len(sys.argv) > 4 else 8
opt_batch = int(sys.argv[5]) if len(sys.argv) > 5 else 4
seconds = float(sys.argv[6]) if len(sys.argv) > 6 else 8.0
profile = lambda b, h, w: f"frame:{b}x720x1280x3,hw:{h}x{w}"  # noqa: E731  (hw is a shape tensor: its values)
options = {"trt_engine_cache_enable": "True", "trt_engine_cache_path": cache, "trt_timing_cache_enable": "True",
           "trt_timing_cache_path": cache, "trt_fp16_enable": "True", "trt_max_workspace_size": str(8 << 30),
           "trt_profile_min_shapes": profile(1, 192, 320), "trt_profile_opt_shapes": profile(opt_batch, 1600, 2880),
           "trt_profile_max_shapes": profile(max_batch, 2240, 3968)}
start = time.perf_counter()
session = ort.InferenceSession(path, providers=[("TensorrtExecutionProvider", options), ("CUDAExecutionProvider", {})])
print(f"{name}: session created in {time.perf_counter() - start:.0f} s", flush=True)
rng = np.random.default_rng(0)
frames = rng.integers(0, 256, (max_batch, 720, 1280, 3), dtype=np.uint8)
for h, w in ((1600, 2880), (768, 1408)):
    hw = np.array([h, w], np.int32)
    alone = session.run(None, {"frame": frames[:1], "hw": hw})
    for batch in [b for b in (1, 2, 4, 8, 16) if b <= max_batch]:
        inputs = {"frame": frames[:batch], "hw": hw}
        outputs = session.run(None, inputs)
        diff = max(float(np.max(np.abs(o[:1] - a))) for o, a in zip(outputs, alone))
        until = time.perf_counter() + 1.0
        while time.perf_counter() < until:
            session.run(None, inputs)
        runs = 0
        begin = time.perf_counter()
        while time.perf_counter() < begin + seconds:
            session.run(None, inputs)
            runs += 1
        elapsed = time.perf_counter() - begin
        print(f"{name} {h}x{w} batch {batch}: frame 0 against alone: largest difference {diff:.3e}", flush=True)
        print(f"result,{name},{h},{w},{batch},{elapsed / runs * 1000:.1f},{runs * batch / elapsed:.2f}", flush=True)
