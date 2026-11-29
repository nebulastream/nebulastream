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

"""Milestone M4: the output of det2_streams.py (separate, then shared) as two bar panels: compile time and peak memory.
Usage: uv run plot_det2_streams.py OUTPUT.txt OUT.png"""

import re
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

text = open(sys.argv[1]).read()
values = {}
for mode in ("separate", "shared"):
    compiled = re.search(rf"{mode} K=(\d+): compiled in ([\d.]+) s, RSS ([\d.]+) GiB", text)
    inferred = re.search(rf"{mode} K=\d+: \d+ inferences in ([\d.]+) s, RSS [\d.]+ GiB, peak ([\d.]+) GiB", text)
    k = int(compiled.group(1))
    values[mode] = {"compile": float(compiled.group(2)), "after compile": float(compiled.group(3)),
                    "infer": float(inferred.group(1)), "peak": float(inferred.group(2))}

labels = [f"{k} compiled models\n(model operator)", f"One model, {k} streams\n(inference threads)"]
colors = ["#2a78d6", "#eb6834"]
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
# The time of the inferences is left out: in the Python package, the 32 separately compiled models (LATENCY) run on the cores of one
# NUMA node only, which NES's worker threads do not.
panels = [("Compile time (s)", "compile", "{:.0f} s"), ("Peak RSS (GiB)", "peak", "{:.0f} GiB")]
fig, axes = plt.subplots(1, 2, figsize=(7.5, 3.8), dpi=150)
for ax, (title, key, fmt) in zip(axes, panels):
    heights = [values["separate"][key], values["shared"][key]]
    bars = ax.bar([0, 1], heights, color=colors, width=0.6)
    for bar, height in zip(bars, heights):
        ax.annotate(fmt.format(height), (bar.get_x() + bar.get_width() / 2, height), textcoords="offset points", xytext=(0, 3),
                    ha="center", color=ink, fontsize=9)
    ax.set_title(title, color=ink, fontsize=10, loc="left")
    ax.set_xticks([0, 1], labels, fontsize=8, color=muted)
    ax.tick_params(colors=muted, labelsize=8)
    ax.grid(axis="y", color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(grid)
    ax.set_ylim(0, max(heights) * 1.18)
fig.suptitle(f"det2: {k} concurrent inferences at Sideline sizes, one CPU socket", color=ink, fontsize=11, x=0.01, ha="left")
fig.tight_layout()
fig.savefig(sys.argv[2])
print(sys.argv[2])
