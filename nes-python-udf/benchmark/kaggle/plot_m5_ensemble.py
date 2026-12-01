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

"""Milestone M5: score of the ensemble over all 120 training videos against its run time (run_m5_ensemble.sh: lines
"SET score unweighted wall_seconds"), one point per detector set; frames per second on the second axis label.
Usage: uv run plot_m5_ensemble.py SCORES.txt FRAMES OUT.png"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

path, frames, out = sys.argv[1], int(sys.argv[2]), sys.argv[3]
rows = [line.split() for line in open(path) if line.strip()]
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
fig, axes = plt.subplots(1, 2, figsize=(10, 3.8), dpi=150)
names = {"v2s": "S", "v2m": "M", "v2l": "L", "v2xl": "XL"}
labels = ["+".join(names[m] for m in r[0].split(",")) for r in rows]
x = list(range(len(rows)))
for ax, col, title in ((axes[0], 1, "Score (impacts ×1000)"), (axes[1], 2, "Score (unweighted)")):
    values = [float(r[col]) for r in rows]
    ax.bar(x, values, 0.6, color="#2a78d6")
    for i, v in enumerate(values):
        ax.text(i, v + 0.0005, f"{v:.3f}", ha="center", fontsize=8, color=ink)
    ax.set_ylim(0.93, 0.952)
    ax.set_xticks(x, [f"{l}\n{frames / float(r[3]):.0f} frames/s" for l, r in zip(labels, rows)], fontsize=8)
    ax.set_title(title, fontsize=10, color=ink, loc="left")
    ax.tick_params(colors=muted, labelsize=8)
    ax.grid(axis="y", color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(grid)
fig.suptitle(f"Ensemble over all 120 training videos ({frames} frames, 3 A100s, detectors FP16, mapper FP32)",
             fontsize=10, color=ink, x=0.01, ha="left")
fig.tight_layout()
fig.savefig(out)
print(out)
