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

"""Milestone M5: frames per second of each stage-2 detector of the ensemble on one A100 (TensorRT FP16, 1 thread; the
result lines of m5_det2_speed.py), and the number of such GPUs that the 4 detectors together need for the video rate.
Usage: uv run plot_m5_det2.py SPEED_LOG OUT.png"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

log, out = sys.argv[1:3]
fps = {}
for line in open(log):
    if line.startswith("result,"):
        _, model, h, w, threads, value = line.strip().split(",")
        if threads == "1":
            fps[(model.replace("det_", "effnet "), f"{h}x{w}")] = float(value)
models = list(dict.fromkeys(m for m, _ in fps))
sizes = [("1600x2880", "Sideline 1600x2880"), ("768x1408", "Endzone 768x1408")]
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
colors = {"1600x2880": "#2a78d6", "768x1408": "#a8c8ef"}

fig, (ax, bx) = plt.subplots(1, 2, figsize=(10, 4), dpi=150, gridspec_kw={"width_ratios": [3, 1.3]})
width = 0.38
for k, (size, label) in enumerate(sizes):
    xs = [i + (k - 0.5) * width for i in range(len(models))]
    values = [fps.get((m, size), 0) for m in models]
    ax.bar(xs, values, width - 0.04, color=colors[size], label=label)
    for x, v in zip(xs, values):
        ax.text(x, v + 2, f"{v:.0f}", ha="center", fontsize=7, color=ink)
ax.axhline(59.94, color=muted, linewidth=0.8, linestyle="--")
ax.text(len(models) - 0.5, 62, "video rate 59.94", fontsize=7, color=muted, ha="right")
ax.set_xticks(range(len(models)), models)
ax.set_title("One detector on one A100 (TensorRT FP16)", fontsize=10, color=ink, loc="left")
ax.set_ylabel("Frames per second", fontsize=9, color=muted)
ax.legend(frameon=False, fontsize=8, labelcolor=ink)

gpus = [59.94 * sum(1 / fps[(m, size)] for m in models if (m, size) in fps) for size, _ in sizes]
bx.bar(range(2), gpus, 0.6, color=[colors[s] for s, _ in sizes])
for i, g in enumerate(gpus):
    bx.text(i, g + 0.1, f"{g:.1f}", ha="center", fontsize=8, color=ink)
bx.set_xticks(range(2), ["Sideline", "Endzone"])
bx.set_title(f"A100s for all {len(models)} at 59.94 frames/s", fontsize=10, color=ink, loc="left")
bx.set_ylabel("GPUs (detectors only)", fontsize=9, color=muted)
for a in (ax, bx):
    a.tick_params(colors=muted, labelsize=8)
    a.grid(axis="y", color=grid, linewidth=0.8)
    a.set_axisbelow(True)
    for side in ("top", "right"):
        a.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        a.spines[side].set_color(grid)
fig.tight_layout()
fig.savefig(out)
print(out, [f"{g:.2f}" for g in gpus])
