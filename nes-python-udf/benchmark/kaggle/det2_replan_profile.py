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

"""Milestone M4: ONNX Runtime's profile of det2 on the GPU while two sizes alternate (1600x2880, 1600x2944; both cached
in the algorithm cache after the first runs): time per run, and the kernel time per op type of the last two runs.
Usage: uv run det2_replan_profile.py DET2.onnx"""
import json, collections, sys, time
import numpy as np, onnxruntime as ort
ort.preload_dlls(); ort.set_default_logger_severity(3)
so = ort.SessionOptions(); so.enable_profiling = True
s = ort.InferenceSession(sys.argv[1], so, providers=[("CUDAExecutionProvider", {"cudnn_conv_algo_search": "HEURISTIC", "arena_extend_strategy": "kSameAsRequested"})])
rng = np.random.default_rng(0)
sizes = [(1600, 2880), (1600, 2944)] * 6
for h, w in sizes:
    t = time.perf_counter(); s.run(None, {"image": rng.random((1, h*w*3), dtype=np.float32), "hw": np.array([h, w], np.int32)}); print(f"{(time.perf_counter()-t)*1000:.0f}", end=" ")
print()
path = s.end_profiling()
ev = json.load(open(path))
runs = [e for e in ev if e.get("name") == "model_run"]
print("model_run", [round(e["dur"]/1000) for e in runs])
# per run, sum node kernel times by op
kernels = [e for e in ev if e.get("cat") == "Node" and e["name"].endswith("_kernel_time")]
for i, r in enumerate(runs[-2:]):
    inside = [k for k in kernels if r["ts"] <= k["ts"] <= r["ts"] + r["dur"]]
    by = collections.Counter()
    for k in inside: by[k["args"].get("op_name")] += k["dur"]
    print("run", len(runs)-2+i, "kernel sum", sum(by.values())//1000, "ms; top", [(o, d//1000) for o, d in by.most_common(5)])
