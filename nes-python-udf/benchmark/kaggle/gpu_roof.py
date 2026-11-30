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

"""Milestone M4: the GPU time of each model alone (ONNX Runtime 1.22.0, CUDA, batch 1, warm session, the same input size
each run) and how busy the GPU is meanwhile (nvidia-smi every 0.2 s): the upper bound for one GPU without batching.
Usage: uv run gpu_roof.py"""

import subprocess, threading, time, numpy as np, onnxruntime as ort
ort.preload_dlls()
D = "/data-ssd/lukas/kaggle-nfl/m2/onnx"
cuda = [("CUDAExecutionProvider", {"cudnn_conv_algo_search": "HEURISTIC"})]
frame = np.random.default_rng(0).integers(0, 255, (1, 720, 1280, 3), dtype=np.uint8)
def util_during(fn, seconds=6):
    samples = []; stop = threading.Event()
    def sample():
        while not stop.is_set():
            out = subprocess.run(["nvidia-smi", "--query-gpu=utilization.gpu", "--format=csv,noheader,nounits"], capture_output=True, text=True).stdout
            samples.append(int(out.strip())); time.sleep(0.2)
    t = threading.Thread(target=sample); t.start()
    n = 0; start = time.time()
    while time.time() - start < seconds: fn(); n += 1
    elapsed = time.time() - start; stop.set(); t.join()
    return elapsed / n * 1000, sum(samples[2:]) / max(1, len(samples[2:]))
for name, feed in [("det1", {"frame": frame}),
                   ("det2 1600x2880", {"image": np.random.default_rng(0).random((1, 1600 * 2880 * 3), dtype=np.float32), "hw": np.array([1600, 2880], np.int32)}),
                   ("det2 768x1408", {"image": np.random.default_rng(0).random((1, 768 * 1408 * 3), dtype=np.float32), "hw": np.array([768, 1408], np.int32)}),
                   ("mapper 22 helmets", {"frame": frame, "boxes": np.array([[[100 + 60 * (i // 10), 100 + 100 * (i % 10), 130 + 60 * (i // 10), 130 + 100 * (i % 10)] for i in range(22)]], np.float32), "helmet_size": np.array([[0.02]], np.float32)})]:
    model = "det2.onnx" if name.startswith("det2") else ("det1.onnx" if name == "det1" else "mapper.onnx")
    s = ort.InferenceSession(f"{D}/{model}", providers=cuda)
    s.run(None, feed)
    ms, util = util_during(lambda: s.run(None, feed))
    print(f"{name}: {ms:.1f} ms per inference alone (same size, warm), GPU busy {util:.0f}%", flush=True)
