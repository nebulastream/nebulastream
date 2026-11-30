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

"""Milestone M4 under long load: two charts of one run over time (seconds since the first traced inference event, monotonic
clock). OUT_PREFIX_throughput.png: frames per second of det1, det2 and the mapper (inference trace, BIN-second bins) and of
the output (rows in the result file, from samples.txt, divided by the run's rows per frame). OUT_PREFIX_memory.png: resident
memory of the systest process (samples.txt: monotonic time, result rows, RSS bytes, CPU seconds).
Usage: uv run plot_m4_long.py OUT_PREFIX RUN_DIR FRAMES [BIN]"""

import csv
import glob
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

prefix, run, frames = sys.argv[1], sys.argv[2], int(sys.argv[3])
bin_seconds = float(sys.argv[4]) if len(sys.argv) > 4 else 10.0
events = {}
for p in glob.glob(f"{run}/trace/*.csv"):
    name = p.split("/")[-1].split("-")[0].replace(".onnx", "")
    events[name] = [row for row in csv.DictReader(open(p))]
origin = min(float(row["start"]) for rows in events.values() for row in rows if float(row["start"]) > 0)
samples = [tuple(float(x) for x in line.split()) for line in open(f"{run}/samples.txt")]
samples = [(t - origin, rows, rss, cpu) for t, rows, rss, cpu in samples]
rows_per_frame = max(rows for _, rows, _, _ in samples) / frames

ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"


def style(ax, title, ylabel):
    ax.set_title(title, fontsize=10, color=ink, loc="left")
    ax.set_xlabel("Seconds since the first inference", fontsize=9, color=muted)
    ax.set_ylabel(ylabel, fontsize=9, color=muted)
    ax.tick_params(colors=muted, labelsize=8)
    ax.grid(axis="y", color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(grid)


fig, ax = plt.subplots(figsize=(9, 4), dpi=150)
colors = {"det1": "#a8a69c", "det2": "#2a78d6", "mapper": "#1b4f8c"}
for name in ("det1", "det2", "mapper"):
    ends = sorted(float(row["end"]) - origin for row in events.get(name, []) if row["kind"] == "infer")
    if not ends:
        continue
    bins = int(ends[-1] // bin_seconds) + 1
    counts = [0] * bins
    for end in ends:
        counts[int(end // bin_seconds)] += 1
    ax.plot([(i + 0.5) * bin_seconds for i in range(bins)], [c / bin_seconds for c in counts], color=colors[name], linewidth=1.5,
            label=name)
output_t, output_rate = [], []
step = max(1, int(bin_seconds // 5))
for a, b in zip(samples[::step], samples[step::step]):
    output_t.append((a[0] + b[0]) / 2)
    output_rate.append((b[1] - a[1]) / rows_per_frame / (b[0] - a[0]))
ax.plot(output_t, output_rate, color="#d9822b", linewidth=1.5, label="output (frames/s from result rows)")
ax.axhline(59.94, color=muted, linewidth=0.8, linestyle="--")
ax.text(5, 62, "video rate 59.94", fontsize=7, color=muted)
style(ax, f"Throughput under long load ({frames} frames)", "Frames per second")
ax.legend(frameon=False, fontsize=8, labelcolor=ink, loc="lower center", ncol=4)
fig.tight_layout()
fig.savefig(f"{prefix}_throughput.png")

fig, ax = plt.subplots(figsize=(9, 3.2), dpi=150)
ax.plot([t for t, _, _, _ in samples], [rss / 2**30 for _, _, rss, _ in samples], color="#2a78d6", linewidth=1.5)
style(ax, "Resident memory of the NES process", "GiB")
fig.tight_layout()
fig.savefig(f"{prefix}_memory.png")
print(f"{prefix}_throughput.png {prefix}_memory.png")
