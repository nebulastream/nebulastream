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

"""Milestone M4: RSS over time of M4 runs (rss.txt of mem_probe.sh: seconds, KiB), one line per run, with the memory
budget of NES's buffers as a reference line.
Usage: uv run plot_m4_memory.py OUT.png BUDGET_GIB LABEL=RSS.txt [...]"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

out, budget = sys.argv[1], float(sys.argv[2])
runs = [arg.split("=", 1) for arg in sys.argv[3:]]
colors = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100"]
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"

fig, ax = plt.subplots(figsize=(8, 4.5), dpi=150)
for (label, path), color in zip(runs, colors):
    points = [line.split() for line in open(path) if len(line.split()) == 2]
    t = [int(p[0]) for p in points]
    gib = [int(p[1]) / 2**20 for p in points]
    ax.plot(t, gib, color=color, linewidth=2, label=label)
    peak = max(range(len(gib)), key=gib.__getitem__)
    ax.annotate(f"{gib[peak]:.0f} GiB", (t[peak], gib[peak]), textcoords="offset points", xytext=(0, 6),
                ha="center", color=ink, fontsize=8)
ax.axhline(budget, color=muted, linewidth=1, linestyle="--")
ax.text(ax.get_xlim()[1], budget, f"NES buffer budget ({budget:.0f} GiB) ", color=muted, fontsize=8, ha="right", va="bottom")
ax.set_xlabel("Time since start (s)", color=muted, fontsize=9)
ax.set_ylabel("Process RSS (GiB)", color=muted, fontsize=9)
ax.set_title("Memory of one M4 query (57594_000923 Sideline)", color=ink, fontsize=11, loc="left")
ax.tick_params(colors=muted, labelsize=9)
ax.grid(axis="y", color=grid, linewidth=0.8)
ax.set_axisbelow(True)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color(grid)
ax.set_ylim(bottom=0)
ax.legend(frameon=False, fontsize=9, labelcolor=ink, loc="upper right")
fig.tight_layout()
fig.savefig(out)
print(out)
