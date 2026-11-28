# /// script
# requires-python = "==3.12.*"
# dependencies = ["openvino==2025.3.0", "numpy"]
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

"""Milestone M4: time per inference of det1 and det2 in OpenVINO 2025.3 (the runtime of NES), with the compile settings of
NES (OpenVinoRuntimeBackend.cpp: ACCURACY, LATENCY, no CPU pinning) and with OpenVINO's defaults. det2 runs at one input
size several times (warm) and at alternating sizes (as in a video, where the zoom of stage 2 changes).
Usage: uv run bench_models_ov.py ONNX_DIR [ROUNDS]"""

import sys
import time

import numpy as np
import openvino as ov

model_dir = sys.argv[1]
rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 5
core = ov.Core()
nes_config = {"EXECUTION_MODE_HINT": "ACCURACY", "PERFORMANCE_HINT": "LATENCY", "ENABLE_CPU_PINNING": False}
rng = np.random.default_rng(1)
frame = rng.integers(0, 256, size=(1, 720, 1280, 3), dtype=np.uint8)


def det2_inputs(model, h, w):
    inputs = {}
    for port in model.inputs:
        name = port.get_any_name()
        if "hw" in name:
            inputs[port] = np.array([h, w], dtype=np.int32)
        else:
            inputs[port] = rng.random((1, h * w * 3), dtype=np.float32)
    return inputs


for label, config in (("NES settings", nes_config), ("OpenVINO defaults", {})):
    print(f"== {label}; threads: {core.get_property('CPU', 'INFERENCE_NUM_THREADS')}", flush=True)
    det1 = core.compile_model(ov.convert_model(f"{model_dir}/det1.onnx"), "CPU", config)
    print("det1 threads", det1.get_property("INFERENCE_NUM_THREADS"), "precision", det1.get_property("INFERENCE_PRECISION_HINT"))
    request = det1.create_infer_request()
    times = []
    for _ in range(rounds):
        started = time.time()
        request.infer({det1.inputs[0]: frame})
        times.append(time.time() - started)
    print("det1 s per frame:", " ".join(f"{t:.3f}" for t in times), flush=True)
    det2 = core.compile_model(ov.convert_model(f"{model_dir}/det2.onnx"), "CPU", config)
    request = det2.create_infer_request()
    for sizes in (((1152, 2048),) * rounds, ((1152, 2048), (1088, 1920), (1152, 2048), (1216, 2176), (1152, 2048))):
        times = []
        for h, w in sizes:
            started = time.time()
            request.infer(det2_inputs(det2, h, w))
            times.append(time.time() - started)
        print("det2", "x".join(str(s) for s in sizes[0]), "...:", " ".join(f"{t:.3f}" for t in times), flush=True)
