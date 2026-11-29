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

"""Milestone M4: memory that one compiled det2 holds after inferences at growing stage-2 sizes. Compiles det2 (OpenVINO
IR, image [1, h·w·3] float32 and hw [2] int32) once with NES's compile hints, infers at each size H×W (multiples of 64,
as stage2_hw gives), and prints the process RSS after each inference.
Usage: uv run det2_memory.py DET2.xml HxW [HxW...]"""

import sys

import numpy as np
import openvino as ov


def rss_mib():
    for line in open("/proc/self/status"):
        if line.startswith("VmRSS"):
            return int(line.split()[1]) / 1024
    return 0.0


core = ov.Core()
model = core.read_model(sys.argv[1])
print(f"read: {rss_mib():.0f} MiB", flush=True)
compiled = core.compile_model(model, "CPU", {
    "EXECUTION_MODE_HINT": "ACCURACY", "PERFORMANCE_HINT": "LATENCY", "ENABLE_CPU_PINNING": False})
request = compiled.create_infer_request()
print(f"compiled: {rss_mib():.0f} MiB", flush=True)
for size in sys.argv[2:]:
    h, w = (int(part) for part in size.split("x"))
    image = np.random.default_rng(0).random((1, h * w * 3), dtype=np.float32)
    request.infer({"image": image, "hw": np.array([h, w], dtype=np.int32)})
    print(f"after {h}x{w}: {rss_mib():.0f} MiB", flush=True)
