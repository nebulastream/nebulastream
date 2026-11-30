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

"""Milestone M4: progress of a run over time, both as a share of the final count: frames the mapper has inferred (from the
inference trace) and rows in the result file (from output_growth.txt: monotonic time and line count, sampled during the run).
Both use the monotonic clock, so they share the time axis (seconds since the first traced inference event).
Usage: uv run plot_m4_watermark.py OUT.png RUN_DIR"""

import csv
import glob
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

out, run = sys.argv[1], sys.argv[2]
events = [row for p in glob.glob(f"{run}/trace/*.csv") for row in csv.DictReader(open(p))]
origin = min(float(row["start"]) for row in events if float(row["start"]) > 0)
mapper = sorted(
    float(row["end"]) - origin
    for p in glob.glob(f"{run}/trace/mapper-*.csv")
    for row in csv.DictReader(open(p))
    if row["kind"] == "infer"
)
samples = [tuple(map(float, line.split())) for line in open(f"{run}/output_growth.txt")]
samples = [(t - origin, n) for t, n in samples]
final_rows = samples[-1][1]

ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
fig, ax = plt.subplots(figsize=(8.5, 4), dpi=150)
ax.plot(mapper, [100 * (i + 1) / len(mapper) for i in range(len(mapper))], color="#a8a69c", linewidth=2, label="Frames inferred by the mapper")
ax.plot([t for t, _ in samples], [100 * n / final_rows for _, n in samples], color="#2a78d6", linewidth=2, label="Rows in the result file")
ax.set_xlabel("Seconds since the first inference", fontsize=9, color=muted)
ax.set_ylabel("Share of the final count (%)", fontsize=9, color=muted)
ax.set_title("Windows after the stream-table join now close during the stream (4x video, 120:30 windows)", fontsize=10, color=ink, loc="left")
ax.legend(frameon=False, fontsize=8, labelcolor=ink, loc="upper left")
ax.tick_params(colors=muted, labelsize=8)
ax.grid(axis="y", color=grid, linewidth=0.8)
ax.set_axisbelow(True)
ax.set_ylim(0, 105)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color(grid)
fig.tight_layout()
fig.savefig(out)
print(out)
