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

"""Milestone M4: memory and time of K concurrent det2 inferences, with K separately compiled models (as NES's model operator:
LATENCY, one thread per inference) or with one model compiled for K streams (as optimizer.inference_threads: THROUGHPUT).
K threads each infer every size H×W once, starting at a different size, so that every model or stream sees every size.
Prints the RSS after the compile, the peak RSS and the wall time of the inferences.
Usage: uv run det2_streams.py DET2.xml separate|shared K HxW [HxW...]"""

import sys
import threading
import time

import numpy as np
import openvino as ov


def status(field):
    for line in open("/proc/self/status"):
        if line.startswith(field):
            return int(line.split()[1]) / 2**20
    return 0.0


path, mode, k = sys.argv[1], sys.argv[2], int(sys.argv[3])
sizes = [tuple(int(part) for part in size.split("x")) for size in sys.argv[4:]]
core = ov.Core()
model = core.read_model(path)
start = time.time()
if mode == "separate":
    config = {"EXECUTION_MODE_HINT": "ACCURACY", "PERFORMANCE_HINT": "LATENCY", "INFERENCE_NUM_THREADS": 1, "ENABLE_CPU_PINNING": False}
    requests = [core.compile_model(model, "CPU", config).create_infer_request() for _ in range(k)]
else:
    config = {"EXECUTION_MODE_HINT": "ACCURACY", "PERFORMANCE_HINT": "THROUGHPUT", "NUM_STREAMS": k, "INFERENCE_NUM_THREADS": k,
              "ENABLE_CPU_PINNING": False}
    compiled = core.compile_model(model, "CPU", config)
    print(f"streams: {compiled.get_property('NUM_STREAMS')}", flush=True)
    requests = [compiled.create_infer_request() for _ in range(k)]
print(f"{mode} K={k}: compiled in {time.time() - start:.1f} s, RSS {status('VmRSS'):.1f} GiB", flush=True)

inputs = {(h, w): {"image": np.random.default_rng(0).random((1, h * w * 3), dtype=np.float32), "hw": np.array([h, w], dtype=np.int32)}
          for h, w in sizes}


def run(index):
    for step in range(len(sizes)):
        requests[index].infer(inputs[sizes[(index + step) % len(sizes)]])


start = time.time()
threads = [threading.Thread(target=run, args=(index,)) for index in range(k)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
print(f"{mode} K={k}: {k * len(sizes)} inferences in {time.time() - start:.1f} s, RSS {status('VmRSS'):.1f} GiB, "
      f"peak {status('VmHWM'):.1f} GiB", flush=True)
