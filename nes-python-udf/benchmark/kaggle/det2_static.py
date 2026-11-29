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

"""Milestone M4: memory and time of one det2 at one input size H×W, compiled with dynamic shapes (as NES does) or for that
one size (the input hw replaced by a constant, the image shape fixed, so that every shape in the model is static).
Compiles with NES's hints and one inference thread (NES builds OpenVINO with THREADING=SEQ), infers the same random image
ROUNDS times, and prints the RSS after the compile and after the inferences, the time per inference, and whether all
output shapes are static. With --compare, it also runs the other variant on the same image and prints the largest
difference of the outputs (run it in a separate process for the memory numbers).
Usage: uv run det2_static.py DET2.xml dynamic|static HxW [ROUNDS] [--compare]"""

import sys
import time

import numpy as np
import openvino as ov
import openvino.opset13 as ops


def rss_gib():
    for line in open("/proc/self/status"):
        if line.startswith("VmRSS"):
            return int(line.split()[1]) / 2**20
    return 0.0


def build(core, path, mode, h, w):
    model = core.read_model(path)
    if mode == "static":
        hw = next(p for p in model.get_parameters() if p.get_friendly_name() == "hw")
        image = next(p for p in model.get_parameters() if p.get_friendly_name() == "image")
        hw.output(0).replace(ops.constant(np.array([h, w], dtype=np.int32)).output(0))
        model = ov.Model(model.outputs, [image], "det2_static")
        model.reshape({"image": ov.PartialShape([1, h * w * 3])})
    config = {"EXECUTION_MODE_HINT": "ACCURACY", "PERFORMANCE_HINT": "LATENCY", "INFERENCE_NUM_THREADS": 1, "ENABLE_CPU_PINNING": False}
    return core.compile_model(model, "CPU", config)


def infer(compiled, mode, image, h, w):
    request = compiled.create_infer_request()
    feed = {"image": image} if mode == "static" else {"image": image, "hw": np.array([h, w], dtype=np.int32)}
    return request, feed


path, mode = sys.argv[1], sys.argv[2]
h, w = (int(part) for part in sys.argv[3].split("x"))
rounds = int(sys.argv[4]) if len(sys.argv) > 4 and sys.argv[4].isdigit() else 3
compare = "--compare" in sys.argv
core = ov.Core()
image = np.random.default_rng(0).random((1, h * w * 3), dtype=np.float32)

compiled = build(core, path, mode, h, w)
print(f"{mode} {h}x{w}: compiled, RSS {rss_gib():.2f} GiB, static outputs: "
      f"{all(output.get_partial_shape().is_static for output in compiled.outputs)}", flush=True)
request, feed = infer(compiled, mode, image, h, w)
times = []
for _ in range(rounds):
    start = time.time()
    request.infer(feed)
    times.append(time.time() - start)
print(f"{mode} {h}x{w}: after {rounds} inferences RSS {rss_gib():.2f} GiB, {min(times):.2f} s per inference (best)", flush=True)

if compare:
    outputs = [request.get_output_tensor(index).data.copy() for index in range(len(compiled.outputs))]
    other = "dynamic" if mode == "static" else "static"
    other_request, other_feed = infer(build(core, path, other, h, w), other, image, h, w)
    other_request.infer(other_feed)
    for index, output in enumerate(outputs):
        theirs = other_request.get_output_tensor(index).data
        print(f"output {index}: shape {output.shape} vs {theirs.shape}, max abs difference "
              f"{np.max(np.abs(output - theirs)) if output.shape == theirs.shape else 'shape differs'}", flush=True)
