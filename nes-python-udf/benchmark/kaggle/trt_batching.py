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

"""Milestone M4: batching on ONNX Runtime's TensorRT provider in FP16 (TensorRT 10.9), with the batchable exports of
export_batched.py (det1: frame [B, 720, 1280, 3]; det2: image [B, h*w*3], hw). One engine per model with a batch range
1-8 (optimized for batch 4). For each (threads, batch) the threads run their own session in a loop for SECONDS, inputs in
host memory as NES passes them; prints frames per second, ms per frame and the gain against 1 thread at batch 1, and
the largest output difference of a frame in a batch of 8 against the same frame alone.
det2 gets one engine per size class (own cache directory): Sideline 1600x2880 with batch 1-2, Endzone 768x1408 with
batch 1-8. With one engine for batch 1-8 (or 1-4) up to 1600x2880, TensorRT found no implementation for a convolution
(blocks_2) and failed to build.
Usage: uv run trt_batching.py BATCH_ONNX_DIR CACHE_DIR [SECONDS] [MODELS (det1,det2_sideline,det2_endzone)]"""

import ctypes
import os
import sys
import threading
import time

import numpy as np
import tensorrt_libs

for library in ("libnvinfer.so.10", "libnvinfer_plugin.so.10", "libnvonnxparser.so.10"):
    ctypes.CDLL(os.path.join(os.path.dirname(tensorrt_libs.__file__), library), mode=ctypes.RTLD_GLOBAL)
import onnxruntime as ort  # noqa: E402

ort.preload_dlls()
ort.set_default_logger_severity(3)
model_dir, cache = sys.argv[1], sys.argv[2]
seconds = float(sys.argv[3]) if len(sys.argv) > 3 else 4.0
os.makedirs(cache, exist_ok=True)
rng = np.random.default_rng(0)
SIDELINE, ENDZONE = (1600, 2880), (768, 1408)


def options(profiles):
    return {"trt_engine_cache_enable": "True", "trt_engine_cache_path": cache, "trt_timing_cache_enable": "True",
            "trt_timing_cache_path": cache, "trt_fp16_enable": "True", "trt_max_workspace_size": str(16 << 30),
            "trt_profile_min_shapes": profiles[0], "trt_profile_opt_shapes": profiles[1], "trt_profile_max_shapes": profiles[2]}


det2_profile = lambda b, h, w: f"image:{b}x{h * w * 3},hw:{h}x{w}"  # noqa: E731  (shape tensor hw: its values)
MODELS = {
    "det1": (("frame:1x720x1280x3", "frame:4x720x1280x3", "frame:8x720x1280x3"),
             [("", lambda b: {"frame": rng.integers(0, 255, (b, 720, 1280, 3), dtype=np.uint8)})]),
    "det2_sideline": ((det2_profile(1, *SIDELINE), det2_profile(2, *SIDELINE), det2_profile(2, *SIDELINE)),
                      [(f" {SIDELINE[0]}x{SIDELINE[1]}", lambda b: {"image": rng.random((b, SIDELINE[0] * SIDELINE[1] * 3), dtype=np.float32),
                                                                    "hw": np.array(SIDELINE, np.int32)})]),
    "det2_endzone": ((det2_profile(1, *ENDZONE), det2_profile(4, *ENDZONE), det2_profile(8, *ENDZONE)),
                     [(f" {ENDZONE[0]}x{ENDZONE[1]}", lambda b: {"image": rng.random((b, ENDZONE[0] * ENDZONE[1] * 3), dtype=np.float32),
                                                                 "hw": np.array(ENDZONE, np.int32)})]),
}
CONFIGS = {"det1": [(1, 1), (4, 1), (1, 2), (1, 4), (1, 8), (2, 4), (4, 4)], "det2_sideline": [(1, 1), (4, 1), (1, 2), (2, 2), (4, 2)],
           "det2_endzone": [(1, 1), (4, 1), (1, 2), (1, 4), (1, 8), (2, 4), (4, 4)]}
selected = sys.argv[4].split(",") if len(sys.argv) > 4 else list(MODELS)

for name, (profiles, cases) in MODELS.items():
    if name not in selected:
        continue
    path = f"{model_dir}/{name.split('_')[0]}.onnx"
    engine_options = options(profiles)
    engine_options["trt_engine_cache_path"] = os.path.join(cache, name)
    os.makedirs(engine_options["trt_engine_cache_path"], exist_ok=True)
    providers = [("TensorrtExecutionProvider", engine_options), ("CUDAExecutionProvider", {})]
    start = time.perf_counter()
    sessions = [ort.InferenceSession(path, providers=providers)]  # builds the engine once; the others load it
    sessions += [ort.InferenceSession(path, providers=providers) for _ in range(3)]
    print(f"{name}: 4 sessions created in {time.perf_counter() - start:.0f} s", flush=True)
    for label, make in cases:
        largest = max(b for _, b in CONFIGS[name])
        batch8 = make(largest)
        alone = {k: (v[:1] if v.ndim > 1 else v) for k, v in batch8.items()}
        a = sessions[0].run(None, batch8)
        b = sessions[0].run(None, alone)
        diff = max(float(np.max(np.abs(x[:1] - y))) for x, y in zip(a, b))
        base = None
        for threads, batch in CONFIGS[name]:
            feeds = [make(batch) for _ in range(threads)]
            for t in range(threads):
                sessions[t].run(None, feeds[t])
            counts = [0] * threads
            stop = time.perf_counter() + seconds

            def loop(t):
                while time.perf_counter() < stop:
                    sessions[t].run(None, feeds[t])
                    counts[t] += 1

            began = time.perf_counter()
            workers = [threading.Thread(target=loop, args=(t,)) for t in range(threads)]
            for w in workers:
                w.start()
            for w in workers:
                w.join()
            elapsed = time.perf_counter() - began
            fps = sum(counts) * batch / elapsed
            base = base or fps
            print(f"{name}{label}: {threads} thread(s) x batch {batch}: {fps:6.1f} frames/s, {1000 / fps:5.1f} ms per frame "
                  f"({fps / base:.2f}x)", flush=True)
        print(f"{name}{label}: frame 1 of a batch of {largest} against alone: largest output difference {diff:.2e}", flush=True)
