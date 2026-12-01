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

"""Milestone M5: OUT_PREFIX_accuracy.png: average precision (IoU 0.35) against GPU time per frame for each stage-2 detector
at input scales (m5_det2_accuracy.py result lines; INT8 marked). OUT_PREFIX_batch.png: frames per second of det_v2xl by
batch size at two sizes (m5_det2_batch.py result lines).
Usage: uv run plot_m5_tradeoffs.py ACCURACY.txt BATCH.txt OUT_PREFIX"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

accuracy_path, batch_path, prefix = sys.argv[1:4]
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
colors = {"det_v2s": "#a8c8ef", "det_v2m": "#5b9be0", "det_v2l": "#2a78d6", "det_v2xl": "#1b4f8c"}


def style(ax, title, xlabel, ylabel):
    ax.set_title(title, fontsize=10, color=ink, loc="left")
    ax.set_xlabel(xlabel, fontsize=9, color=muted)
    ax.set_ylabel(ylabel, fontsize=9, color=muted)
    ax.tick_params(colors=muted, labelsize=8)
    ax.grid(color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(grid)


rows = [line.strip().split(",") for line in open(accuracy_path) if line.startswith("result,")]
fig, ax = plt.subplots(figsize=(8, 4.5), dpi=150)
for model, color in colors.items():
    points = sorted((float(r[8]), float(r[4]), float(r[3])) for r in rows if r[1] == model and r[2] == "fp16")
    if not points:
        continue
    ax.plot([p[0] for p in points], [p[1] for p in points], color=color, marker="o", markersize=5, linewidth=2,
            label=model.replace("det_", "effnet ") + " FP16")
    for ms, ap, scale in points:
        if model == "det_v2xl":
            ax.annotate(f"{scale:g}", (ms, ap), textcoords="offset points", xytext=(6, -10), fontsize=7, color=muted)
int8 = sorted((float(r[8]), float(r[4])) for r in rows if r[1] == "det_v2xl" and r[2] in ("qdq", "int8"))
if int8:
    ax.plot([p[0] for p in int8], [p[1] for p in int8], color="#d9822b", marker="s", markersize=5, linewidth=2,
            linestyle="--", label="effnet v2xl INT8 (scales 1.0, 0.9, 0.8)")
ax.text(0.01, 0.96, "labels: input scale of effnet v2xl", transform=ax.transAxes, fontsize=7, color=muted)
style(ax, "Accuracy against GPU time per frame (240 labelled frames, input sizes of the pipeline times a scale)",
      "ms per frame on one A100 (one thread)", "Average precision, IoU 0.35")
ax.legend(frameon=False, fontsize=8, labelcolor=ink, loc="lower right")
fig.tight_layout()
fig.savefig(f"{prefix}_accuracy.png")

rows = [line.strip().split(",") for line in open(batch_path) if line.startswith("result,")]
fig, ax = plt.subplots(figsize=(7, 3.6), dpi=150)
for (h, w), color, label in (((1600, 2880), "#2a78d6", "Sideline 1600x2880"), ((768, 1408), "#a8c8ef", "Endzone 768x1408")):
    points = [(int(r[4]), float(r[6])) for r in rows if int(r[2]) == h and int(r[3]) == w]
    ax.plot([p[0] for p in points], [p[1] for p in points], color=color, marker="o", markersize=5, linewidth=2, label=label)
    for b, fps in points:
        ax.annotate(f"{fps:.1f}", (b, fps), textcoords="offset points", xytext=(0, 6), fontsize=7, color=ink, ha="center")
ax.set_xscale("log", base=2)
ax.set_xticks([1, 2, 4, 8], ["1", "2", "4", "8"])
ax.set_ylim(0, 75)
style(ax, "effnet v2xl, TensorRT FP16: frames per second by batch size", "Frames per batch", "Frames per second")
ax.legend(frameon=False, fontsize=8, labelcolor=ink)
fig.tight_layout()
fig.savefig(f"{prefix}_batch.png")
print(f"{prefix}_accuracy.png {prefix}_batch.png")
