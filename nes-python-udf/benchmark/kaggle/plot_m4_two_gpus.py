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

"""Milestone M4: steady-state frames per second of each inference stage (middle 60 % of its frames, from the inference
trace) for each run directory, with the video frame rate as a line.
Usage: uv run plot_m4_two_gpus.py OUT.png LABEL=RUN_DIR..."""

import csv
import glob
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

out, runs = sys.argv[1], [arg.split("=", 1) for arg in sys.argv[2:]]
stages = ["det1", "det2", "mapper"]
rates = {}
for label, path in runs:
    for p in glob.glob(f"{path}/trace/*.csv"):
        name = p.split("/")[-1].split("-")[0].replace(".onnx", "")
        ends = sorted(float(x["end"]) for x in csv.DictReader(open(p)) if x["kind"] == "infer")
        n = len(ends)
        a, b = int(n * 0.2), int(n * 0.8)
        rates[(label, name)] = (b - a) / (ends[b] - ends[a])
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
colors = ["#a8a69c", "#2a78d6", "#1b4f8c"]
fig, ax = plt.subplots(figsize=(8.5, 4), dpi=150)
width = 0.8 / len(runs)
for index, (label, _) in enumerate(runs):
    positions = [s + (index - (len(runs) - 1) / 2) * width for s in range(len(stages))]
    values = [rates.get((label, stage), 0) for stage in stages]
    ax.bar(positions, values, width * 0.95, color=colors[index % len(colors)], label=label)
    for x, v in zip(positions, values):
        ax.text(x, v + 2, f"{v:.0f}", ha="center", fontsize=7, color=ink)
ax.axhline(59.94, color="#d9822b", linewidth=1.2)
ax.text(len(stages) - 0.55, 63, "video rate 59.94", ha="right", fontsize=7, color="#d9822b")
ax.set_xticks(range(len(stages)), stages, fontsize=9, color=muted)
ax.set_ylabel("Frames per second (steady state)", fontsize=9, color=muted)
ax.set_title("A second GPU nearly doubles det2 (57594_000923 Sideline, TensorRT FP16)", fontsize=10, color=ink, loc="left")
ax.legend(frameon=False, fontsize=8, labelcolor=ink, loc="upper left")
ax.tick_params(colors=muted, labelsize=8)
ax.grid(axis="y", color=grid, linewidth=0.8)
ax.set_axisbelow(True)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color(grid)
fig.tight_layout()
fig.savefig(out)
print(out)
