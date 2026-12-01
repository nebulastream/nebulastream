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

"""Milestone M5: one stage-2 detector of the ensemble (export_det2_resize.py) on TensorRT FP16 through ONNX Runtime 1.22.0.
It compares the outputs with TensorFlow's outputs in det2_resize_check.npz (offsets{i}, centers{i}) and measures frames per
second on one GPU at each check size (Endzone 768x1408, Sideline 1600x2880), with 1 and with 4 threads that share the
session. Inputs are in host memory, as in the NES ONNX operator. Prints one CSV line per measurement:
result,MODEL,H,W,THREADS,FRAMES_PER_SECOND
M5_QDQ=1: the model has Q/DQ nodes (m5_det2_qdq.py), explicit INT8.
M5_INT8_TABLE=FILE: INT8 (with FP16 fallback) with the TensorRT calibration cache FILE in CACHE_DIR.
Usage: uv run m5_det2_speed.py MODEL_NAME DET2.onnx CHECK.npz CACHE_DIR [SECONDS]"""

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
name, path, check_path, cache = sys.argv[1:5]
seconds = float(sys.argv[5]) if len(sys.argv) > 5 else 10.0
checks = np.load(check_path)
cases = [(checks[f"frame{i}"], checks[f"hw{i}"], {k: checks[f"{k}{i}"] for k in ("offsets", "centers") if f"{k}{i}" in checks})
         for i in range(2)]
profile = lambda h, w: f"hw:{h}x{w}"  # noqa: E731  (shape tensor: its values)
options = {"trt_engine_cache_enable": "True", "trt_engine_cache_path": cache, "trt_timing_cache_enable": "True",
           "trt_timing_cache_path": cache, "trt_fp16_enable": "True", "trt_max_workspace_size": str(8 << 30),
           "trt_profile_min_shapes": profile(192, 320), "trt_profile_opt_shapes": profile(1600, 2880),
           "trt_profile_max_shapes": profile(2240, 3968)}
if os.environ.get("M5_INT8_TABLE"):  # INT8 with FP16 fallback, TensorRT calibration cache (m5_det2_calibrate.py) in CACHE_DIR
    options.update({"trt_int8_enable": "True", "trt_int8_calibration_table_name": os.environ["M5_INT8_TABLE"],
                    "trt_int8_use_native_calibration_table": "True"})
if os.environ.get("M5_QDQ") == "1":  # a model with Q/DQ nodes (m5_det2_qdq.py)
    options["trt_int8_enable"] = "True"
start = time.perf_counter()
session = ort.InferenceSession(path, providers=[("TensorrtExecutionProvider", options), ("CUDAExecutionProvider", {})])
print(f"{name}: session created in {time.perf_counter() - start:.0f} s", flush=True)
names = [o.name for o in session.get_outputs()]
for frame, hw, reference in cases:
    outputs = dict(zip(names, session.run(None, {"frame": frame, "hw": hw})))
    for key, value in reference.items():
        got = outputs[key]
        diff = np.abs(got.astype(np.float64) - value.astype(np.float64))
        print(f"{name} at {hw[0]}x{hw[1]}: {key} shape {got.shape}, largest difference to TensorFlow {diff.max():.3e}, "
              f"mean {diff.mean():.3e}, value range {np.abs(value).max():.3e}", flush=True)

for frame, hw, _ in cases:
    for threads in (1, 4):
        counts = [0] * threads
        stop = time.perf_counter() + 2.0
        def work(i, until):
            while time.perf_counter() < until:
                session.run(None, {"frame": frame, "hw": hw})
                counts[i] += 1
        warm = [threading.Thread(target=work, args=(i, stop)) for i in range(threads)]
        for t in warm: t.start()
        for t in warm: t.join()
        counts = [0] * threads
        begin = time.perf_counter()
        runs = [threading.Thread(target=work, args=(i, begin + seconds)) for i in range(threads)]
        for t in runs: t.start()
        for t in runs: t.join()
        fps = sum(counts) / (time.perf_counter() - begin)
        print(f"result,{name},{hw[0]},{hw[1]},{threads},{fps:.2f}", flush=True)
