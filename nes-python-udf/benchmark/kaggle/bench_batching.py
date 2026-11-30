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

"""Milestone M4: what batching and hidden copies could gain on the GPU (ONNX Runtime 1.22.0, CUDA, one session, one thread,
warm, the same input size each run), with the batchable exports of export_batched.py.
- Batching: time per frame at batch sizes 1, 2, 4, 8, and the largest difference between a frame's outputs in a batch and
  alone.
- Copies: det2 with inputs and outputs in host memory (as NES passes them now) against inputs already on the GPU and
  outputs left there (IoBinding); the difference is the most that asynchronous copies from pinned memory could hide.
Usage: uv run bench_batching.py BATCH_ONNX_DIR [ROUNDS]"""

import sys
import time

import numpy as np
import onnxruntime as ort

ort.preload_dlls()
model_dir = sys.argv[1]
rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 10
cuda = [("CUDAExecutionProvider", {"cudnn_conv_algo_search": "HEURISTIC"})]
rng = np.random.default_rng(0)


def per_run(session, feed):
    session.run(None, feed)
    session.run(None, feed)
    start = time.perf_counter()
    for _ in range(rounds):
        outputs = session.run(None, feed)
    return (time.perf_counter() - start) / rounds * 1000, outputs


cases = [("det1", lambda b: {"frame": rng.integers(0, 255, (b, 720, 1280, 3), dtype=np.uint8)})]
for h, w in ((1600, 2880), (768, 1408)):
    cases.append((f"det2 {h}x{w}", lambda b, h=h, w=w: {"image": rng.random((b, h * w * 3), dtype=np.float32),
                                                         "hw": np.array([h, w], np.int32)}))
for name, make in cases:
    session = ort.InferenceSession(f"{model_dir}/{name.split()[0]}.onnx", providers=cuda)
    base = None
    single_outputs = None
    for batch in (1, 2, 4, 8):
        feed = make(batch)
        try:
            ms, outputs = per_run(session, feed)
        except Exception as error:  # noqa: BLE001
            print(f"{name} batch {batch}: {str(error)[:120]}", flush=True)
            break
        if batch == 1:
            base = ms
            single_feed = feed
            single_outputs = outputs
        else:
            first = {k: (v[:1] if k != "hw" else v) for k, v in feed.items()}
            alone = session.run(None, first)
            diff = max(float(np.max(np.abs(a[:1] - b))) for a, b in zip(outputs, alone))
        print(f"{name} batch {batch}: {ms:.1f} ms per run, {ms / batch:.1f} ms per frame ({base / (ms / batch):.2f}x)"
              + (f", frame 1 in the batch vs alone: max diff {diff:.2e}" if batch > 1 else ""), flush=True)

# Copies: det2 at the mean Sideline size, batch 1.
session = ort.InferenceSession(f"{model_dir}/det2.onnx", providers=cuda)
h, w = 1600, 2880
image = rng.random((1, h * w * 3), dtype=np.float32)
hw = np.array([h, w], np.int32)
host_ms, _ = per_run(session, {"image": image, "hw": hw})
binding = session.io_binding()
binding.bind_ortvalue_input("image", ort.OrtValue.ortvalue_from_numpy(image, "cuda", 0))
binding.bind_cpu_input("hw", hw)
for output in session.get_outputs():
    binding.bind_output(output.name, "cuda", 0)
session.run_with_iobinding(binding)
start = time.perf_counter()
for _ in range(rounds):
    session.run_with_iobinding(binding)
binding.synchronize_outputs()
device_ms = (time.perf_counter() - start) / rounds * 1000
print(f"det2 {h}x{w} copies: host memory in and out {host_ms:.1f} ms, inputs and outputs on the GPU {device_ms:.1f} ms "
      f"(copies {host_ms - device_ms:.1f} ms per frame)", flush=True)
