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

"""Milestone M4: det2 with the resize inside (export_det2_resize.py) against det2 fed with TensorFlow's resize, on the
test inputs of det2_resize_check.npz. ONNX Runtime 1.22.0: the CPU provider for both, then TensorRT FP32 and FP16 for the
new model against the CPU provider's old model; also the time per run on TensorRT with the inputs in host memory.
Usage: uv run check_det2_resize.py NEW_DET2.onnx OLD_DET2.onnx CHECK.npz CACHE_DIR"""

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
new_path, old_path, check_path, cache = sys.argv[1:5]
checks = np.load(check_path)
cases = [(checks[f"frame{i}"], checks[f"hw{i}"], checks[f"image{i}"]) for i in range(2)]
old = ort.InferenceSession(old_path, providers=["CPUExecutionProvider"])
expected = [dict(zip([o.name for o in old.get_outputs()], old.run(None, {"image": image, "hw": hw}))) for _, hw, image in cases]


def compare(label, session):
    for (frame, hw, _), reference in zip(cases, expected):
        outputs = dict(zip([o.name for o in session.get_outputs()], session.run(None, {"frame": frame, "hw": hw})))
        diffs = ", ".join(f"{name} {float(np.max(np.abs(value - reference[name]))):.2e}" for name, value in outputs.items())
        print(f"{label} at {hw[0]}x{hw[1]}: largest differences to the old det2 on the CPU: {diffs}", flush=True)


compare("new det2, CPU provider", ort.InferenceSession(new_path, providers=["CPUExecutionProvider"]))
profile = lambda h, w: f"hw:{h}x{w}"  # noqa: E731  (shape tensor: its values)
for precision in ("fp32", "fp16"):
    options = {"trt_engine_cache_enable": "True", "trt_engine_cache_path": cache, "trt_timing_cache_enable": "True",
               "trt_timing_cache_path": cache, "trt_fp16_enable": str(precision == "fp16"), "trt_max_workspace_size": str(8 << 30),
               "trt_profile_min_shapes": profile(192, 320), "trt_profile_opt_shapes": profile(1600, 2880),
               "trt_profile_max_shapes": profile(2240, 3968)}
    start = time.perf_counter()
    session = ort.InferenceSession(new_path, providers=[("TensorrtExecutionProvider", options), ("CUDAExecutionProvider", {})])
    print(f"TensorRT {precision}: session created in {time.perf_counter() - start:.0f} s", flush=True)
    compare(f"new det2, TensorRT {precision}", session)
    for frame, hw, _ in cases:
        session.run(None, {"frame": frame, "hw": hw})
        begin = time.perf_counter()
        for _ in range(20):
            session.run(None, {"frame": frame, "hw": hw})
        print(f"new det2, TensorRT {precision} at {hw[0]}x{hw[1]}: {(time.perf_counter() - begin) / 20 * 1000:.1f} ms per run", flush=True)
