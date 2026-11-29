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

"""Milestone M4: wall time and peak RSS of M4 runs on one video, as two bar panels.
Usage: uv run plot_m4_gpu.py OUT.png LABEL=WALL_S,PEAK_GIB [...]"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

runs = [(arg.split("=", 1)[0], *map(float, arg.split("=", 1)[1].split(","))) for arg in sys.argv[2:]]
colors = ["#2a78d6", "#1baf7a", "#eb6834", "#eda100", "#8a5cd1"]
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
fig, axes = plt.subplots(1, 2, figsize=(10, 3.6), dpi=150, sharey=True)
for ax, (title, index, unit) in zip(axes, (("Wall time (s)", 1, "s"), ("Peak RSS (GiB)", 2, "GiB"))):
    values = [run[index] for run in runs]
    bars = ax.barh(range(len(runs)), values, color=colors[: len(runs)], height=0.6)
    for bar, value in zip(bars, values):
        ax.annotate(f"{value:.0f} {unit}", (value, bar.get_y() + bar.get_height() / 2), textcoords="offset points", xytext=(4, 0),
                    va="center", color=ink, fontsize=9)
    ax.set_title(title, color=ink, fontsize=10, loc="left")
    ax.set_yticks(range(len(runs)), [run[0] for run in runs], color=muted, fontsize=9)
    ax.invert_yaxis()
    ax.tick_params(colors=muted, labelsize=8)
    ax.grid(axis="x", color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(grid)
    ax.set_xlim(0, max(values) * 1.2)
fig.suptitle("One M4 query (57594_000923 Sideline), 64 CPUs", color=ink, fontsize=11, x=0.01, ha="left")
fig.tight_layout()
fig.savefig(sys.argv[1])
print(sys.argv[1])
