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

"""Milestone M4: scores of steps 3-5 run sequentially (four random seeds) and in chunks of C frames with W warm-up frames
(chunk_steps345.py on the 57583_000082 Endzone recording, scored with score_submission.py). The values are in this
script, copied from the runs recorded in FINDINGS.md.
Usage: uv run plot_chunk_scores.py OUT.png"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

sequential = [("seed 111", 0.9875), ("seed 222", 0.9884), ("seed 333", 0.9754), ("seed 444", 0.9872)]
chunks = [("C=120, W=30", 0.9914), ("C=60, W=10", 0.9881), ("C=60, W=30", 0.9845), ("C=60, W=20", 0.9431),
          ("C=30, W=20", 0.9430)]
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
fig, ax = plt.subplots(figsize=(9, 4), dpi=150)
labels = [n for n, _ in sequential] + [n for n, _ in chunks]
values = [v for _, v in sequential] + [v for _, v in chunks]
colors = ["#a8a69c"] * len(sequential) + ["#2a78d6"] * len(chunks)
ax.bar(range(len(values)), values, color=colors, width=0.65)
lo, hi = min(v for _, v in sequential), max(v for _, v in sequential)
ax.axhspan(lo, hi, color="#a8a69c", alpha=0.18, linewidth=0)
ax.text(len(values) - 0.5, hi + 0.001, "range of the sequential seeds", ha="right", fontsize=7, color=muted)
for i, v in enumerate(values):
    ax.text(i, v + 0.0015, f"{v:.4f}", ha="center", fontsize=7, color=ink)
ax.set_ylim(0.93, 1.0)
ax.set_xticks(range(len(values)), labels, fontsize=7, color=muted, rotation=20)
ax.set_ylabel("Score (impacts ×1000)", fontsize=9, color=muted)
ax.set_title("Steps 3-5 in chunks with warm-up (blue) against sequential runs (gray), one Endzone video",
             fontsize=9, color=ink, loc="left")
ax.tick_params(colors=muted, labelsize=8)
ax.grid(axis="y", color=grid, linewidth=0.8)
ax.set_axisbelow(True)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color(grid)
fig.tight_layout()
fig.savefig(sys.argv[1])
print(sys.argv[1])
