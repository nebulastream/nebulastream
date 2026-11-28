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
"""Milestone M4: phases of one video (57583_000082 Endzone) from the thread sampler, before and after the parallel model
compile. The phase bounds (seconds) come from FINDINGS.md. Usage: uv run plot_m4_phases.py OUT.png"""
import sys

import matplotlib.pyplot as plt

PHASES = ["Model conversion (ovc)", "Query plan serialization", "Model compile", "Models (32 threads)", "Steps 3-5", "After the query"]
COLORS = ["#9aa5b1", "#c9b48a", "#d1603d", "#3b6ea8", "#6a9f58", "#7d6b9e"]
RUNS = {
    "Serial compile": [30, 50, 107, 173, 50, 40],
    "Parallel compile": [30, 50, 25, 168, 40, 50],
}
fig, ax = plt.subplots(figsize=(9, 2.8))
for row, (label, spans) in enumerate(RUNS.items()):
    left = 0
    for phase, span, color in zip(PHASES, spans, COLORS):
        ax.barh(row, span, left=left, color=color, edgecolor="white", linewidth=2, label=phase if row == 0 else None)
        left += span
    ax.text(left + 4, row, f"{left} s", va="center", fontsize=9)
ax.set_yticks(range(len(RUNS)), list(RUNS))
ax.invert_yaxis()
ax.set_xlabel("Wall time (s)")
ax.set_xlim(0, 500)
ax.set_title("One video in NES: where the time goes", loc="left", fontsize=11)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
ax.legend(ncol=3, fontsize=8, frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.3))
fig.tight_layout()
fig.savefig(sys.argv[1], dpi=150)
