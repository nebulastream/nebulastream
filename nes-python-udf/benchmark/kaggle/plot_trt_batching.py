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

"""Milestone M4: frames per second of det1 and det2 on TensorRT FP16 per (threads x batch), from trt_batching.py's output
files, one panel per model and size, with the video frame rate (59.94) as a line.
Usage: uv run plot_trt_batching.py OUT.png RESULT.txt..."""

import collections
import re
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

out, files = sys.argv[1], sys.argv[2:]
data = collections.OrderedDict()
for path in files:
    for line in open(path):
        m = re.match(r"(\S+)(?: (\d+x\d+))?: (\d) thread\(s\) x batch (\d+):\s+([\d.]+) frames/s", line)
        if m:
            name = m.group(1).replace("_sideline", "").replace("_endzone", "") + (f" at {m.group(2)}" if m.group(2) else "")
            data.setdefault(name, []).append((f"{m.group(3)}×{m.group(4)}", float(m.group(5))))
titles = {"det1": "det1 (720×1280 frame)", "det2 at 1600x2880": "det2, mean Sideline size (1600×2880)",
          "det2 at 768x1408": "det2, typical Endzone size (768×1408)"}
ink, muted, grid, blue, gray = "#2b2b2a", "#6b6b66", "#e4e3de", "#2a78d6", "#a8a69c"
fig, axes = plt.subplots(1, len(data), figsize=(4.2 * len(data), 3.8), dpi=150, sharey=True)
for ax, (name, rows) in zip(axes, data.items()):
    labels = [r[0] for r in rows]
    values = [r[1] for r in rows]
    best = max(values)
    colors = [blue if v == best else (ink if l == "4×1" else gray) for l, v in zip(labels, values)]
    ax.bar(range(len(rows)), values, color=colors, width=0.65)
    for i, v in enumerate(values):
        ax.text(i, v + 4, f"{v:.0f}", ha="center", fontsize=7, color=ink)
    ax.axhline(59.94, color="#d9822b", linewidth=1.2)
    ax.set_xticks(range(len(rows)), labels, fontsize=8, color=muted)
    ax.set_title(titles.get(name, name), fontsize=9, color=ink, loc="left")
    ax.set_xlabel("threads × batch", fontsize=8, color=muted)
    ax.tick_params(colors=muted, labelsize=8)
    ax.grid(axis="y", color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(grid)
axes[0].set_ylabel("Frames per second (one model alone)", fontsize=8, color=muted)
axes[1].text(1.5, 64, "video rate 59.94 frames/s", ha="center", fontsize=7, color="#d9822b")
fig.suptitle("Batching on TensorRT FP16: dark = 4×1 as NES runs now, blue = best", fontsize=10, color=ink, x=0.01, ha="left")
fig.tight_layout()
fig.savefig(out)
print(out)
