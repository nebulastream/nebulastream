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

"""Milestone M4: what a new input size costs det2 on the GPU (ONNX Runtime 1.22.0, CUDA, one session, one thread), per CUDA
provider option set. Runs det2 on the stage-2 sizes of a video in frame order (results/stage2_sizes/<video>.csv, the first
FRAMES frames) and prints the mean time of runs whose size equals the previous run's and of runs with a changed size, and
the largest output difference to the first option set on the last frame.
Usage: uv run det2_replan.py DET2.onnx SIZES.csv [FRAMES]"""

import csv
import sys
import time

import numpy as np
import onnxruntime as ort

ort.preload_dlls()
ort.set_default_logger_severity(3)
model, sizes_csv = sys.argv[1], sys.argv[2]
frames = int(sys.argv[3]) if len(sys.argv) > 3 else 120
sizes = [(int(r[1]), int(r[2])) for r in csv.reader(open(sizes_csv)) if r and r[0].isdigit()][:frames]
rng = np.random.default_rng(0)
VARIANTS = {
    "heuristic": {"cudnn_conv_algo_search": "HEURISTIC"},
    "heuristic, no max workspace": {"cudnn_conv_algo_search": "HEURISTIC", "cudnn_conv_use_max_workspace": "0"},
    "default (no search)": {"cudnn_conv_algo_search": "DEFAULT"},
    "default, no max workspace": {"cudnn_conv_algo_search": "DEFAULT", "cudnn_conv_use_max_workspace": "0"},
}
print(f"{len(sizes)} frames, {len(set(sizes))} distinct sizes, {sum(a != b for a, b in zip(sizes, sizes[1:]))} size changes", flush=True)
reference = None
for name, options in VARIANTS.items():
    session = ort.InferenceSession(model, providers=[("CUDAExecutionProvider", {"arena_extend_strategy": "kSameAsRequested", **options})])
    same, changed = [], []
    previous = None
    for h, w in sizes:
        feed = {"image": rng.random((1, h * w * 3), dtype=np.float32), "hw": np.array([h, w], np.int32)}
        start = time.perf_counter()
        outputs = session.run(None, feed)
        elapsed = (time.perf_counter() - start) * 1000
        (same if (h, w) == previous else changed).append(elapsed)
        previous = (h, w)
    last = {"image": np.random.default_rng(1).random((1, sizes[-1][0] * sizes[-1][1] * 3), dtype=np.float32),
            "hw": np.array(sizes[-1], np.int32)}
    outputs = session.run(None, last)
    diff = "" if reference is None else f", max output difference {max(float(np.max(np.abs(a - b))) for a, b in zip(outputs, reference)):.2e}"
    reference = reference or outputs
    print(f"{name}: same size {np.mean(same[1:]):.1f} ms ({len(same)} runs), changed size {np.mean(changed[1:]):.1f} ms "
          f"({len(changed)} runs){diff}", flush=True)
    del session
