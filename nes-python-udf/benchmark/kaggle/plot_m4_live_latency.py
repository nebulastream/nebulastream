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

"""Milestone M4 live: per frame (in order), when the mapper finished it (inference trace) and when it reached the Video sink
(NES_VIDEO_SINK_TRACE), and when a player that starts with the first frame and plays at 59.94 frames per second shows it
(waiting for late frames). Times are seconds since the first mapper result. Usage: uv run plot_m4_live_latency.py OUT.png RUN_DIR"""

import csv
import glob
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

out, run = sys.argv[1], sys.argv[2]
mapper = sorted(float(r["end"]) for p in glob.glob(f"{run}/trace/mapper-*.csv") for r in csv.DictReader(open(p)) if r["kind"] == "infer")
sink = [float(line.split()[1]) for line in open(f"{run}/sink_trace.txt")]
n = min(len(mapper), len(sink))
t0 = mapper[0]
period = 1001 / 60000
shown = [sink[0]]
for i in range(1, n):
    shown.append(max(shown[-1] + period, sink[i]))
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
fig, ax = plt.subplots(figsize=(9, 4), dpi=150)
frames = list(range(1, n + 1))
ax.plot([m - t0 for m in mapper[:n]], frames, color="#a8a69c", linewidth=1.5, label="mapper finished the frame")
ax.plot([s - t0 for s in sink[:n]], frames, color="#2a78d6", linewidth=1.5, label="frame reached the Video sink")
ax.plot([s - t0 for s in shown], frames, color="#d9822b", linewidth=1.5, label="player shows the frame (59.94 fps, waits when late)")
ax.set_xlabel("Seconds since the first mapper result", fontsize=9, color=muted)
ax.set_ylabel("Frame", fontsize=9, color=muted)
ax.set_title("Frames reach the sink one steps window at a time, several seconds after the mapper", fontsize=10, color=ink, loc="left")
ax.legend(frameon=False, fontsize=8, labelcolor=ink, loc="upper left")
ax.tick_params(colors=muted, labelsize=8)
ax.grid(color=grid, linewidth=0.8)
ax.set_axisbelow(True)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color(grid)
fig.tight_layout()
fig.savefig(out)
print(out)
