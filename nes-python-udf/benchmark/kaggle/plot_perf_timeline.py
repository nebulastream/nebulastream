# /// script
# requires-python = ">=3.12"
# dependencies = ["matplotlib", "numpy"]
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

"""Milestone M4: CPU use of an M4 query over time, stacked by activity (perf_timeline.py's CSV). Activities with less than
1 CPU second are left out.
Usage: uv run plot_perf_timeline.py TIMELINE.csv OUT.png TITLE"""

import collections
import csv
import sys

import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt

rows = list(csv.DictReader(open(sys.argv[1])))
seconds = sorted({float(r["second"]) for r in rows})
step = seconds[1] - seconds[0] if len(seconds) > 1 else 5.0
grid = np.arange(0, max(seconds) + step, step)
series = collections.defaultdict(lambda: np.zeros(len(grid)))
for r in rows:
    series[r["activity"]][int(float(r["second"]) / step)] = float(r["cores"])
order = ["Model conversion (ovc)", "Buffer pool setup", "Inference (ONNX Runtime CUDA)", "Interpreted record access", "Codon UDF code",
         "Inference (OpenVINO)", "Video decoding", "Buffer pool teardown", "Other"]
palette = ["#eb6834", "#8a5cd1", "#2a78d6", "#1baf7a", "#eda100", "#d6409f", "#5b8c00", "#4a3aa8", "#b5b3ab"]
activities = [(name, color) for name, color in zip(order, palette) if name in series and series[name].sum() * step >= 1]
ink, muted, gridline = "#2b2b2a", "#6b6b66", "#e4e3de"

fig, ax = plt.subplots(figsize=(10, 4.6), dpi=150)
ax.stackplot(grid, [series[name] for name, _ in activities], labels=[name for name, _ in activities],
             colors=[color for _, color in activities], linewidth=0.4, edgecolor="white")
ax.set_xlabel("Time since the start of the query (s)", color=muted, fontsize=9)
ax.set_ylabel("CPU cores in use", color=muted, fontsize=9)
ax.set_title(sys.argv[3], color=ink, fontsize=11, loc="left")
ax.tick_params(colors=muted, labelsize=9)
ax.grid(axis="y", color=gridline, linewidth=0.8)
ax.set_axisbelow(True)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color(gridline)
ax.set_xlim(0, grid[-1])
ax.set_ylim(bottom=0)
ax.legend(frameon=False, fontsize=8, labelcolor=ink, loc="upper right", ncol=2)
fig.tight_layout()
fig.savefig(sys.argv[2])
print(sys.argv[2])
