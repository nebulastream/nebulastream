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

"""Milestone M4: one GPU run at a time against concurrent runs. Left: the query's wall time per variant
(run_m4_gpu_trace.sh). Right: time of one Run inside NES with all runs serialized (NES_ONNXRUNTIME_STATS of
trace6_serialize_stats) against each model alone in Python (gpu_roof.py, compare_mapper.py, det2_replan.py).
Usage: uv run plot_gpu_serialize.py OUT.png"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

variants = [("Concurrent, 4 threads,\n32 sessions per model", 184), ("Concurrent, 96 det2\nsessions", 195),
            ("One run at a time,\n32 sessions", 258), ("One run at a time,\n4 sessions, no shrinking", 359)]
models = ["det1", "det2", "mapper"]
nes = [36.5, 223.1, 76.3]
alone = [14.1, 81.1, 17.4]
alone_changed = [None, 245.1, None]
ink, muted, grid, blue, gray, orange = "#2b2b2a", "#6b6b66", "#e4e3de", "#2a78d6", "#a8a69c", "#d9822b"

fig, (left, right) = plt.subplots(1, 2, figsize=(11, 4.2), dpi=150, gridspec_kw={"width_ratios": [1.2, 1]})
labels = [v[0] for v in variants]
left.barh(range(len(variants)), [v[1] for v in variants], color=[blue, gray, gray, gray], height=0.6)
for i, (_, seconds) in enumerate(variants):
    left.text(seconds + 4, i, f"{seconds} s", va="center", fontsize=8, color=ink)
left.set_yticks(range(len(variants)), labels, fontsize=8, color=muted)
left.invert_yaxis()
left.set_xlabel("Wall time of the query (s), 57594_000923 Sideline", fontsize=9, color=muted)
left.set_title("One GPU run at a time is slower", fontsize=10, color=ink, loc="left")

x = range(len(models))
width = 0.27
right.bar([i - width for i in x], nes, width, color=blue, label="In NES, one run at a time")
right.bar(list(x), alone, width, color=gray, label="Alone in Python, same size as before")
right.bar([i + width for i in x], [v or 0 for v in alone_changed], width, color=orange, label="Alone in Python, size changed")
for i in x:
    for offset, value in ((-width, nes[i]), (0, alone[i]), (width, alone_changed[i])):
        if value:
            right.text(i + offset, value + 3, f"{value:.0f}", ha="center", fontsize=7, color=ink)
right.set_xticks(list(x), models, fontsize=9, color=muted)
right.set_ylabel("Time of one Run (ms)", fontsize=9, color=muted)
right.set_title("Each run is slow, not the overlap", fontsize=10, color=ink, loc="left")
right.legend(frameon=False, fontsize=7, labelcolor=ink, loc="upper center", bbox_to_anchor=(0.5, -0.1), ncol=2)
for ax in (left, right):
    ax.tick_params(colors=muted, labelsize=8)
    ax.grid(axis="x" if ax is left else "y", color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(grid)
fig.tight_layout()
fig.savefig(sys.argv[1])
print(sys.argv[1])
