# /// script
# requires-python = "==3.12.*"
# dependencies = ["onnxruntime-gpu[cuda,cudnn]==1.22.0", "numpy"]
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

"""Milestone M4: the mapper without the crop Loop (export_mapper_noloop.py) against the original mapper.onnx: the largest
differences of the outputs on the same frame, boxes and helmet size (ONNX Runtime on the CPU, where both run in float32),
and the time per inference on the GPU (warm, same number of helmets each run) with the GPU's utilization meanwhile.
Usage: uv run compare_mapper.py ORIGINAL.onnx NOLOOP.onnx [N...]"""

import subprocess
import sys
import threading
import time

import numpy as np
import onnxruntime as ort

ort.preload_dlls()
original, noloop = sys.argv[1], sys.argv[2]
counts = [int(n) for n in sys.argv[3:]] or [5, 22, 40]
rng = np.random.default_rng(0)
frame = rng.integers(0, 255, (1, 720, 1280, 3), dtype=np.uint8)


def feed(n):
    top = rng.uniform(-10, 700, n)
    left = rng.uniform(-10, 1260, n)
    size = rng.uniform(12, 40, n)
    boxes = np.stack([top, left, top + size, left + size], axis=1)[None].astype(np.float32)
    return {"frame": frame, "boxes": boxes, "helmet_size": np.array([[0.02]], np.float32)}


cpu = {path: ort.InferenceSession(path, providers=["CPUExecutionProvider"]) for path in (original, noloop)}
for n in counts:
    inputs = feed(n)
    a = cpu[original].run(None, inputs)
    b = cpu[noloop].run(None, inputs)
    diffs = ", ".join(f"{o.name} {float(np.max(np.abs(x - y))):.2e}" for o, x, y in zip(cpu[original].get_outputs(), a, b))
    print(f"N={n} on the CPU, largest differences: {diffs}", flush=True)

cuda = [("CUDAExecutionProvider", {"cudnn_conv_algo_search": "HEURISTIC"})]
for path in (original, noloop):
    session = ort.InferenceSession(path, providers=cuda)
    for n in counts:
        inputs = feed(n)
        session.run(None, inputs)
        samples = []
        stop = threading.Event()

        def sample():
            while not stop.is_set():
                out = subprocess.run(["nvidia-smi", "--query-gpu=utilization.gpu", "--format=csv,noheader,nounits"],
                                     capture_output=True, text=True).stdout
                samples.append(int(out.strip()))
                time.sleep(0.2)

        thread = threading.Thread(target=sample)
        thread.start()
        runs = 0
        start = time.time()
        while time.time() - start < 4:
            session.run(None, inputs)
            runs += 1
        elapsed = time.time() - start
        stop.set()
        thread.join()
        busy = sum(samples[2:]) / max(1, len(samples[2:]))
        print(f"{path.rsplit('/', 2)[-2]}/mapper.onnx N={n} on the GPU: {elapsed / runs * 1000:.1f} ms per inference, GPU busy {busy:.0f}%",
              flush=True)
