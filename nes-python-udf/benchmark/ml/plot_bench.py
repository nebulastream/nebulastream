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

"""Plots the per-row times of bench.py. Usage: uv run plot_bench.py RESULTS.jsonl OUT.png [TITLE]"""
import json
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

SERIES = [("codon", "Codon in NES (port)", "#2a78d6"), ("cpython_port", "CPython (port)", "#eb6834"),
          ("cpython_verbatim", "CPython (published code with its libraries)", "#1baf7a"),
          ("codon_verbatim", "Codon in NES (published code, torch/scipy shims)", "#eda100")]

records = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8")]
records.sort(key=lambda r: (r["case"], r["stage"] != "pre"))
labels = [f"{r['case']} {r['stage']}" for r in records]
SERIES = [entry for entry in SERIES if any(entry[0] in r for r in records)]

fig, ax = plt.subplots(figsize=(9, max(3.5, 0.45 * len(records) * len(SERIES) / 3 + 1.5)), facecolor="#fcfcfb")
ax.set_facecolor("#fcfcfb")
height = 0.8 / len(SERIES) - 0.02
for offset, (key, name, color) in enumerate(SERIES):
    values = [r[key].get("median_ns_per_row", float("nan")) / 1e6 for r in records]
    ys = [i + (offset - (len(SERIES) - 1) / 2) * (height + 0.02) for i in range(len(records))]
    ax.barh(ys, values, height=height, color=color, label=name, edgecolor="#fcfcfb", linewidth=1)
ax.set_xscale("log")
ax.set_yticks(range(len(records)))
ax.set_yticklabels(labels, fontsize=9, color="#0b0b0b")
ax.invert_yaxis()
ax.set_xlabel("time per row (ms, log scale; lower is better)", color="#52514e")
ax.set_title(sys.argv[3] if len(sys.argv) > 3 else "ML pre- and post-processing UDFs: time per row", color="#0b0b0b",
             loc="left", pad=48)
ax.grid(axis="x", color="#e4e3df", linewidth=0.8)
ax.set_axisbelow(True)
for side in ("top", "right", "left"):
    ax.spines[side].set_visible(False)
ax.spines["bottom"].set_color("#c3c2b7")
ax.tick_params(axis="x", colors="#52514e")
ax.tick_params(axis="y", length=0)
ax.legend(loc="lower left", bbox_to_anchor=(0, 1.0), ncol=2, frameon=False, fontsize=9)
fig.tight_layout()
fig.savefig(sys.argv[2], dpi=150)
