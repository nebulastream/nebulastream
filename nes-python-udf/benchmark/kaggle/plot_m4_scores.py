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

"""Milestone M4: dot plot of the competition score per video, NES against K_mat's notebook, from the CSV of
score_videos.py (sets "NES" and "K_mat").
Usage: uv run plot_m4_scores.py SCORES.csv OUT.png [weighted|unweighted]"""

import csv
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

scores_csv, out = sys.argv[1:3]
column = sys.argv[3] if len(sys.argv) > 3 else "weighted"
scores = {}
for row in csv.DictReader(open(scores_csv)):
    scores.setdefault(row["video"], {})[row["set"]] = float(row[column])

videos = sorted(v for v in scores if v != "ALL")
labels = [v.replace("_", " ", 2).replace(" ", "_", 1) for v in videos] + ["All 20 videos"]
rows = videos + ["ALL"]
y = list(range(len(rows)))[::-1]
nes = [scores[v]["NES"] for v in rows]
kmat = [scores[v]["K_mat"] for v in rows]

ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
fig, ax = plt.subplots(figsize=(8, 7.5), dpi=150)
for yy, a, b in zip(y, nes, kmat):
    ax.plot([a, b], [yy, yy], color=grid, linewidth=2, zorder=1)
ax.scatter(kmat, y, s=60, color="#eb6834", edgecolor="white", linewidth=1.5, zorder=3, label="K_mat's notebook (TensorFlow)")
ax.scatter(nes, y, s=60, color="#2a78d6", edgecolor="white", linewidth=1.5, zorder=4, label="NES (one query per video)")
ax.axhline(0.5, color=grid, linewidth=1)
ax.set_yticks(y, labels, color=ink, fontsize=9)
ax.get_yticklabels()[-1].set_fontweight("bold")
ax.tick_params(axis="x", colors=muted, labelsize=9)
ax.tick_params(axis="y", length=0)
ax.grid(axis="x", color=grid, linewidth=0.8)
ax.set_axisbelow(True)
for side in ("top", "right", "left"):
    ax.spines[side].set_visible(False)
ax.spines["bottom"].set_color(grid)
name = "impacts weighted ×1000" if column == "weighted" else "unweighted"
ax.set_xlabel(f"Competition score ({name}), training labels", color=muted, fontsize=9)
ax.set_title("Single-model pipeline on 10 training plays: NES and K_mat's notebook", color=ink, fontsize=11, loc="left", pad=28)
ax.text(scores["ALL"]["NES"], y[-1] - 0.45, f"{scores['ALL']['NES']:.4f}", color=ink, fontsize=8, ha="center", va="top")
ax.text(scores["ALL"]["K_mat"], y[-1] + 0.45, f"{scores['ALL']['K_mat']:.4f}", color=ink, fontsize=8, ha="center", va="bottom")
ax.legend(loc="lower left", bbox_to_anchor=(0, 1.0), ncol=2, frameon=False, fontsize=9, labelcolor=ink, borderaxespad=0.2)
fig.tight_layout()
fig.savefig(out)
print(out)
