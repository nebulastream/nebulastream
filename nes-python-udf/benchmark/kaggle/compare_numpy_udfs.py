# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and

"""Compares kaggle_numpy (array operations) with the code written for Codon, both in this Python: the time and the results of helmets7 and
of steps 3-5 for one window of the recording. Usage, in benchmark/kaggle: python compare_numpy_udfs.py"""

import base64
import json
import os
import sys
import time

here = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(here, "udfs"), os.path.join(here, "cases")]
import numpy as np  # noqa: E402

import kaggle_m4  # noqa: E402
import window_replay  # noqa: E402

rng = np.random.default_rng(1)
detections = []
for size in ((1600, 2880), (1280, 2304), (1600, 2880)) * 4:
    cells = (size[0] // 2) * (size[1] // 2)
    scores = rng.random(cells).astype(np.float32) * 0.05
    # Clusters of neighbouring cells, as a detector gives them, so that boxes overlap.
    for start in rng.integers(0, cells - 8, 25):
        scores[start:start + 6] = rng.random(6)
    offsets = (8 + rng.random((cells, 4)) * 6).astype(np.float32)
    detections.append((offsets.tobytes(), scores.tobytes(), np.array(size, np.int32).tobytes()))
line = json.loads(open(os.path.join(here, "cases/generated/window_replay_inputs.jsonl")).readline())
window = base64.b64decode(line[0]["b64"])

captured = []
run_video = kaggle_m4.run_video


def capture(*arguments):
    captured.append(run_video(*arguments))
    return captured[-1]


def measure():
    start = time.process_time()
    helmets = [kaggle_m4.helmets7(*d) for d in detections]
    middle = time.process_time()
    kaggle_m4.run_video = capture
    window_replay.f(window)
    return helmets, captured.pop(), (middle - start) / len(detections), time.process_time() - middle


helmets_a, rows_a, detection_a, window_a = measure()
import kaggle_numpy  # noqa: E402, F401  (replaces the hot functions)

helmets_b, rows_b, detection_b, window_b = measure()
print(f"helmets7: {detection_a * 1e3:.1f} -> {detection_b * 1e3:.1f} ms, equal: {helmets_a == helmets_b}, "
      f"boxes per frame {sum(map(len, helmets_a)) / 28 / len(helmets_a):.1f}")
a, b = {tuple(r) for r in rows_a}, {tuple(r) for r in rows_b}
print(f"one window: {window_a:.2f} -> {window_b:.2f} s, rows {len(a)} and {len(b)}, in both {len(a & b)}")
