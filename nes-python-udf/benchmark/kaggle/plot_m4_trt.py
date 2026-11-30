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

"""Milestone M4: TensorRT against the CUDA provider. Left: phases of the query on 57594_000923 Sideline (startup until
the first inference, the frames through the inference stages, the work after the last inference) for trace4_noloop,
trace9_trt_fp32_build and trace10_trt_fp16. Right: time of one run of each model alone in Python (det2_replan.py,
trt_det2.py, trt_det1_mapper.py; det2 at the video's sizes in frame order, the mapper with a new helmet count per run).
Usage: uv run plot_m4_trt.py OUT.png"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

runs = [("CUDA provider", (32, 96, 56)), ("TensorRT FP32", (38, 54, 55)), ("TensorRT FP16", (38, 43, 54))]
phases = ["Startup", "Frames through the models", "After the last frame"]
phase_colors = ["#a8a69c", "#2a78d6", "#d9822b"]
models = ["det1", "det2,\nsize unchanged", "det2,\nsize changed", "mapper,\nnew helmet count"]
providers = [("CUDA provider", [14.3, 81.1, 245.1, 289.4], "#a8a69c"), ("TensorRT FP32", [11.3, 54.9, 52.5, 14.4], "#2a78d6"),
             ("TensorRT FP16", [8.9, 40.8, 40.9, 10.0], "#1b4f8c")]
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"

fig, (left, right) = plt.subplots(1, 2, figsize=(11.5, 4.4), dpi=150, gridspec_kw={"width_ratios": [1.1, 1]})
for row, (name, values) in enumerate(runs):
    start = 0
    for value, color in zip(values, phase_colors):
        left.barh(row, value, left=start, color=color, height=0.6, edgecolor="white", linewidth=2)
        left.text(start + value / 2, row, f"{value}", ha="center", va="center", fontsize=8, color="white")
        start += value
    left.text(start + 3, row, f"{start} s", va="center", fontsize=9, color=ink)
left.set_yticks(range(len(runs)), [r[0] for r in runs], fontsize=9, color=muted)
left.invert_yaxis()
left.set_xlim(0, 205)
left.set_xlabel("Seconds, M4 on 57594_000923 Sideline (score 0.9828 / 0.9829 / 0.9838)", fontsize=8, color=muted)
left.set_title("The frames take 43 s instead of 96 s", fontsize=10, color=ink, loc="left")
left.legend(handles=[matplotlib.patches.Patch(color=c, label=p) for p, c in zip(phases, phase_colors)], frameon=False,
            fontsize=7, labelcolor=ink, loc="upper center", bbox_to_anchor=(0.5, -0.16), ncol=3)

width = 0.27
for index, (name, values, color) in enumerate(providers):
    positions = [i + (index - 1) * width for i in range(len(models))]
    right.bar(positions, values, width, color=color, label=name)
    for x, value in zip(positions, values):
        right.text(x, value + 4, f"{value:.0f}", ha="center", fontsize=7, color=ink)
right.set_xticks(range(len(models)), models, fontsize=8, color=muted)
right.set_ylabel("Time of one run alone (ms)", fontsize=9, color=muted)
right.set_title("TensorRT needs no new setup per shape", fontsize=10, color=ink, loc="left")
right.legend(frameon=False, fontsize=7, labelcolor=ink, loc="upper left")
for ax in (left, right):
    ax.tick_params(colors=muted, labelsize=8)
    ax.grid(axis="x" if ax is left else "y", color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(grid)
fig.tight_layout()
fig.savefig(sys.argv[1])
print(sys.argv[1])
