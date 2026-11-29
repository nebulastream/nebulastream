# /// script
# requires-python = "==3.12.*"
# dependencies = ["openvino==2025.3.0", "onnxruntime-gpu[cuda,cudnn]==1.22.0", "numpy"]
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

"""Milestone M4: time per inference of the mapper (map and team model) and, for comparison, det1, on the CPU (OpenVINO 2025.3,
NES's compile hints, one inference thread as with NES's THREADING=SEQ) and on the GPU (ONNX Runtime 1.22.0 with CUDA), for N
helmet boxes per frame. Best of ROUNDS inferences after one warm-up.
Usage: uv run mapper_cost.py ONNX_DIR [ROUNDS] [N...]"""

import sys
import time

import numpy as np
import onnxruntime as ort
import openvino as ov

model_dir = sys.argv[1]
rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 5
counts = [int(n) for n in sys.argv[3:]] or [5, 22, 40]
ort.preload_dlls()
frame = np.random.default_rng(0).integers(0, 255, (1, 720, 1280, 3), dtype=np.uint8)
size = np.array([[0.02]], np.float32)


def boxes(n):
    """N boxes of 30 px in a grid over the frame (top, left, bottom, right in frame pixels)."""
    return np.array([[[100 + 60 * (i // 10), 100 + 100 * (i % 10), 130 + 60 * (i // 10), 130 + 100 * (i % 10)] for i in range(n)]],
                    np.float32).reshape(1, n, 4)


def best(run):
    run()
    times = []
    for _ in range(rounds):
        start = time.perf_counter()
        run()
        times.append(time.perf_counter() - start)
    return min(times) * 1000


core = ov.Core()
config = {"EXECUTION_MODE_HINT": "ACCURACY", "PERFORMANCE_HINT": "LATENCY", "INFERENCE_NUM_THREADS": 1, "ENABLE_CPU_PINNING": False}
cpu_mapper = core.compile_model(core.read_model(f"{model_dir}/mapper"), "CPU", config).create_infer_request()
cpu_det1 = core.compile_model(core.read_model(f"{model_dir}/det1.onnx"), "CPU", config).create_infer_request()
cuda = [("CUDAExecutionProvider", {"cudnn_conv_algo_search": "HEURISTIC"})]
gpu_mapper = ort.InferenceSession(f"{model_dir}/mapper.onnx", providers=cuda)
gpu_det1 = ort.InferenceSession(f"{model_dir}/det1.onnx", providers=cuda)

print(f"det1: CPU {best(lambda: cpu_det1.infer({'frame': frame})):.0f} ms, GPU {best(lambda: gpu_det1.run(None, {'frame': frame})):.1f} ms",
      flush=True)
for n in counts:
    feed = {"frame": frame, "boxes": boxes(n), "helmet_size": size}
    print(f"mapper N={n}: CPU {best(lambda: cpu_mapper.infer(feed)):.0f} ms, GPU {best(lambda: gpu_mapper.run(None, feed)):.1f} ms",
          flush=True)
