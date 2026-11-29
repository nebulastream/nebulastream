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

"""Milestone M4: the output of det2_static.py runs as grouped bars: RSS of one det2 after the inferences, per input size,
with dynamic shapes and compiled for that one size.
Usage: uv run plot_det2_static.py OUTPUT.txt OUT.png"""

import re
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

rss = {}
for mode, size, value in re.findall(r"(dynamic|static) (\d+x\d+): after \d+ inferences RSS ([\d.]+) GiB", open(sys.argv[1]).read()):
    rss[(mode, size)] = float(value)
sizes = sorted({size for _, size in rss}, key=lambda size: int(size.split("x")[0]))
modes = [("dynamic", "Dynamic shapes (as now)", "#2a78d6"), ("static", "Compiled for this one size", "#eb6834")]
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"

fig, ax = plt.subplots(figsize=(7, 4), dpi=150)
width = 0.36
for offset, (mode, label, color) in zip((-width / 2 - 0.01, width / 2 + 0.01), modes):
    heights = [rss[(mode, size)] for size in sizes]
    bars = ax.bar([index + offset for index in range(len(sizes))], heights, width, color=color, label=label)
    for bar, height in zip(bars, heights):
        ax.annotate(f"{height:.2f}", (bar.get_x() + bar.get_width() / 2, height), textcoords="offset points", xytext=(0, 3),
                    ha="center", color=ink, fontsize=8)
ax.set_xticks(range(len(sizes)), [size.replace("x", " × ") for size in sizes], color=muted, fontsize=9)
ax.set_xlabel("det2 input size (stage-2 zoom)", color=muted, fontsize=9)
ax.set_ylabel("RSS after the inferences (GiB)", color=muted, fontsize=9)
ax.set_title("Memory of one det2", color=ink, fontsize=11, loc="left")
ax.tick_params(colors=muted, labelsize=9)
ax.grid(axis="y", color=grid, linewidth=0.8)
ax.set_axisbelow(True)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color(grid)
ax.set_ylim(0, max(rss.values()) * 1.2)
ax.legend(frameon=False, fontsize=9, labelcolor=ink, loc="upper left")
fig.tight_layout()
fig.savefig(sys.argv[2])
print(sys.argv[2])
