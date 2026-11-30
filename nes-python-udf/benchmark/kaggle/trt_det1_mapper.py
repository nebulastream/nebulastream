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

"""Milestone M4: det1 and the loop-free mapper on ONNX Runtime's TensorRT provider (TensorRT 10.9 from pip) against the
CUDA provider: session creation time, median time per run (det1 on random frames; the mapper with a helmet count drawn
from 5-40 per run, profile 1-128 helmets), largest output difference to the CUDA provider on the same inputs.
Usage: uv run trt_det1_mapper.py DET1.onnx MAPPER.onnx CACHE_DIR fp32|fp16 [RUNS]"""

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
det1, mapper, cache, precision = sys.argv[1:5]
runs = int(sys.argv[5]) if len(sys.argv) > 5 else 60
os.makedirs(cache, exist_ok=True)
rng = np.random.default_rng(0)
cuda = {"cudnn_conv_algo_search": "HEURISTIC", "arena_extend_strategy": "kSameAsRequested"}


def trt(profiles=None):
    options = {"trt_engine_cache_enable": "True", "trt_engine_cache_path": cache, "trt_timing_cache_enable": "True",
               "trt_timing_cache_path": cache, "trt_fp16_enable": str(precision == "fp16"), "trt_max_workspace_size": str(8 << 30)}
    if profiles:
        options.update(dict(zip(("trt_profile_min_shapes", "trt_profile_opt_shapes", "trt_profile_max_shapes"), profiles)))
    return options


frame = lambda: rng.integers(0, 255, (1, 720, 1280, 3), dtype=np.uint8)  # noqa: E731


def mapper_feed():
    n = int(rng.integers(5, 41))
    top, left, size = rng.uniform(0, 700, n), rng.uniform(0, 1260, n), rng.uniform(12, 40, n)
    boxes = np.stack([top, left, top + size, left + size], axis=1)[None].astype(np.float32)
    return {"frame": frame(), "boxes": boxes, "helmet_size": np.array([[0.02]], np.float32)}


cases = [("det1", det1, None, lambda: {"frame": frame()}),
         ("mapper", mapper, ("boxes:1x1x4", "boxes:1x22x4", "boxes:1x128x4"), mapper_feed)]
for name, path, profiles, make in cases:
    start = time.perf_counter()
    session = ort.InferenceSession(path, providers=[("TensorrtExecutionProvider", trt(profiles)), ("CUDAExecutionProvider", cuda)])
    created = time.perf_counter() - start
    reference = ort.InferenceSession(path, providers=[("CUDAExecutionProvider", cuda)])
    times, diffs = [], []
    for index in range(runs):
        feed = make()
        begin = time.perf_counter()
        outputs = session.run(None, feed)
        times.append((time.perf_counter() - begin) * 1000)
        if index % 10 == 0:
            diffs.append(max(float(np.max(np.abs(a - b))) for a, b in zip(outputs, reference.run(None, feed))))
        if index == 0:
            for _ in range(3):
                reference.run(None, feed)
    ref_times = []
    for _ in range(runs):
        feed = make()
        begin = time.perf_counter()
        reference.run(None, feed)
        ref_times.append((time.perf_counter() - begin) * 1000)
    print(f"{name} TensorRT {precision}: session created in {created:.1f} s, {np.median(times[1:]):.1f} ms median per run "
          f"(CUDA provider {np.median(ref_times[1:]):.1f} ms); largest output difference {max(diffs):.2e}", flush=True)
