# /// script
# requires-python = ">=3.12"
# dependencies = ["matplotlib"]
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

"""Milestone M4: the trace of the inference sources (NES_INFERENCE_TRACE_DIR). Prints per model: buffers and rows, how long
its threads waited for input and inferred, how full its channel was, how long finished buffers waited to be passed on,
and how often the sink in front found the channel full. Draws one lane per inference thread over time: waiting for input
(light) and inferring (dark).
Usage: uv run plot_inference_trace.py TRACE_DIR OUT.png TITLE"""

import collections
import csv
import glob
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

trace_dir, out, title = sys.argv[1:4]
models = {}
for path in sorted(glob.glob(os.path.join(trace_dir, "*.csv"))):
    name = os.path.basename(path).split("-")[0].removesuffix(".onnx")
    models[name] = list(csv.DictReader(open(path)))
order = [name for name in ("det1", "det2", "mapper") if name in models] + [name for name in models if name not in ("det1", "det2", "mapper")]
start = min(float(r["start"]) for rows in models.values() for r in rows if r["kind"] in ("wait", "infer"))
end = max(float(r["end"]) for rows in models.values() for r in rows if r["kind"] in ("wait", "infer"))

print(f"span of the traces: {end - start:.1f} s")
for name in order:
    rows = models[name]
    infers = [r for r in rows if r["kind"] == "infer"]
    waits = [r for r in rows if r["kind"] == "wait"]
    results = [r for r in rows if r["kind"] == "result"]
    refused = sum(int(r["rows"]) for r in rows if r["kind"] == "refused")
    threads = len({r["thread"] for r in infers})
    infer_s = sum(float(r["end"]) - float(r["start"]) for r in infers)
    wait_s = sum(float(r["end"]) - float(r["start"]) for r in waits)
    first = min(float(r["start"]) for r in infers)
    last = max(float(r["end"]) for r in infers)
    queued = sum(int(r["queued"]) for r in waits) / max(1, len(waits))
    result_wait = sum(float(r["end"]) - float(r["start"]) for r in results) / max(1, len(results))
    print(f"{name}: {len(infers)} buffers, {sum(int(r['rows']) for r in infers)} rows, {threads} threads, active "
          f"{first - start:.0f}-{last - start:.0f} s; inferring {infer_s:.0f} s ({infer_s / (threads * (last - first)):.0%} of "
          f"the threads' time while active), waiting for input {wait_s:.0f} s; per buffer {infer_s / len(infers) * 1000:.0f} ms; "
          f"left in the channel on take: {queued:.2f}; result waits {result_wait * 1000:.1f} ms; sink found it full {refused} times")

colors = {"wait": "#d3d1c7", "infer": "#2a78d6"}
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
lanes = [(name, thread) for name in order for thread in sorted({int(r["thread"]) for r in models[name] if r["kind"] == "infer"})]
fig, ax = plt.subplots(figsize=(10, 0.32 * len(lanes) + 1.6), dpi=150)
for lane, (name, thread) in enumerate(lanes):
    for kind in ("wait", "infer"):
        spans = [(float(r["start"]) - start, float(r["end"]) - float(r["start"])) for r in models[name]
                 if r["kind"] == kind and int(r["thread"]) == thread]
        ax.broken_barh(spans, (lane - 0.38, 0.76), facecolors=colors[kind], linewidth=0)
ax.set_yticks(range(len(lanes)), [f"{name} {thread + 1}" for name, thread in lanes], fontsize=8, color=muted)
ax.invert_yaxis()
ax.set_xlabel("Time since the first inference source started (s)", color=muted, fontsize=9)
ax.set_title(title, color=ink, fontsize=11, loc="left")
ax.tick_params(colors=muted, labelsize=8)
ax.grid(axis="x", color=grid, linewidth=0.8)
ax.set_axisbelow(True)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color(grid)
ax.set_xlim(0, end - start)
handles = [matplotlib.patches.Patch(color=colors["wait"], label="Waiting for input"), matplotlib.patches.Patch(color=colors["infer"], label="Inferring")]
ax.legend(handles=handles, frameon=False, fontsize=8, labelcolor=ink, loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=2)
fig.tight_layout()
fig.savefig(out)
print(out)
