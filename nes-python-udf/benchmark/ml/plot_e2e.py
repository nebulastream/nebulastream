# /// script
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

"""Plots e2e_bench.py results: time per row in NES queries, one panel per query shape (pre, post, pre + model + post).
The last measured record of each case, shape and variant counts. Usage: uv run plot_e2e.py RESULTS.jsonl OUT.png"""
import json
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402

SERIES = [(("INLINE", "port"), "INLINE (Codon), port", "#2a78d6"),
          (("INLINE", "verbatim"), "INLINE (Codon), published code + shims", "#eda100"),
          (("IN_PROCESS", "port"), "IN_PROCESS (CPython), port", "#eb6834"),
          (("IN_PROCESS", "verbatim"), "IN_PROCESS (CPython), published code + libraries", "#1baf7a")]
SHAPES = [("pre", "pre only"), ("post", "post only"), ("e2e", "pre + MODEL_INFERENCE + post")]

values = {}
for line in open(sys.argv[1], encoding="utf-8"):
    record = json.loads(line)
    if "seconds_per_row" in record and record["seconds_per_row"] > 0:
        values[(record["case"], record["shape"], record["execution"], record["level"])] = record["seconds_per_row"] * 1e3
cases = sorted({key[0] for key in values})

fig, axes = plt.subplots(1, 3, figsize=(15, 0.62 * len(cases) + 2.2), sharey=True, facecolor="#fcfcfb")
height = 0.2
for ax, (shape, title) in zip(axes, SHAPES):
    ax.set_facecolor("#fcfcfb")
    for offset, (variant, name, color) in enumerate(SERIES):
        ys, xs = [], []
        for i, case in enumerate(cases):
            value = values.get((case, shape, *variant))
            if value is not None:
                ys.append(i + (offset - 1.5) * (height + 0.01))
                xs.append(value)
        ax.barh(ys, xs, height=height, color=color, label=name, edgecolor="#fcfcfb", linewidth=1)
    ax.set_xscale("log")
    ax.set_title(title, color="#0b0b0b", loc="left", fontsize=11)
    ax.grid(axis="x", color="#e4e3df", linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color("#c3c2b7")
    ax.tick_params(axis="x", colors="#52514e", labelsize=8)
    ax.tick_params(axis="y", length=0)
    ax.set_xlabel("ms per row (log)", color="#52514e", fontsize=9)
axes[0].set_yticks(range(len(cases)))
axes[0].set_yticklabels(cases, fontsize=9, color="#0b0b0b")
axes[0].invert_yaxis()
handles = [Patch(color=color, label=name) for _, name, color in SERIES]
fig.legend(handles=handles, loc="upper left", bbox_to_anchor=(0.01, 0.995), ncol=4, frameon=False, fontsize=9)
fig.suptitle("ML UDFs in NES queries: time per row, INLINE against IN_PROCESS (one worker thread)", x=0.01, y=1.04,
             ha="left", color="#0b0b0b", fontsize=12)
fig.tight_layout()
fig.savefig(sys.argv[2], dpi=150, bbox_inches="tight")
