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

"""Milestone M4: CPU cores in use per second over one M4 run, by thread group (perf, cpu-clock at 99 Hz, CLOCK_MONOTONIC),
with the span of the frames through the models from the inference trace (first line of the CSV).
Usage: uv run plot_m4_query_profile.py PROFILE.csv OUT.png"""

import collections
import csv
import re
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

path, out = sys.argv[1:3]
first, last = map(float, re.findall(r"[\d.]+", open(path).readline())[:2])
data = collections.defaultdict(dict)
for row in csv.DictReader(line for line in open(path) if not line.startswith("#")):
    data[row["group"]][int(row["second"])] = float(row["cores"])
seconds = list(range(max(max(v) for v in data.values()) + 1))
order = ["Main thread (startup)", "Source and inference threads", "Worker threads (query pipelines, UDFs)", "Other"]
colors = {"Main thread (startup)": "#a8a69c", "Source and inference threads": "#2a78d6",
          "Worker threads (query pipelines, UDFs)": "#d9822b", "Other": "#d3d1c7"}
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
fig, ax = plt.subplots(figsize=(10, 4), dpi=150)
groups = [g for g in order if g in data]
ax.stackplot(seconds, [[data[g].get(s, 0.0) for s in seconds] for g in groups], labels=groups,
             colors=[colors[g] for g in groups], step="post", linewidth=0)
ax.axvspan(first, last, color="#2a78d6", alpha=0.07, linewidth=0)
top = ax.get_ylim()[1]
ax.text((first + last) / 2, top * 0.93, "frames through det1, det2, mapper", ha="center", fontsize=8, color=ink)
ax.text(last + 1, top * 0.6, "assign_video: one call,\none thread, all frames", fontsize=8, color=ink)
ax.text(0.5, top * 0.6, "startup", fontsize=8, color=ink)
ax.set_xlabel("Seconds since the systest process started (57594_000923 Sideline, TensorRT FP16)", fontsize=8, color=muted)
ax.set_ylabel("CPU cores busy", fontsize=9, color=muted)
ax.set_title("After the frames, one thread runs steps 3-5 for 23 s", fontsize=10, color=ink, loc="left")
ax.legend(frameon=False, fontsize=7, labelcolor=ink, loc="upper right")
ax.tick_params(colors=muted, labelsize=8)
ax.grid(axis="y", color=grid, linewidth=0.8)
ax.set_axisbelow(True)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color(grid)
ax.set_xlim(0, seconds[-1] + 1)
fig.tight_layout()
fig.savefig(out)
print(out)
