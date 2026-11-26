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

"""Plots bench.py per-row times before and after a change: Codon before, Codon after, CPython port, CPython published
code, for the UDFs whose Codon time changed by more than --min-change. Usage:
uv run plot_fixes.py BEFORE.jsonl[,MORE.jsonl] AFTER.jsonl OUT.png [--min-change 1.2]"""
import json
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402


def load(paths):
    values = {}
    for path in paths.split(","):
        for line in open(path, encoding="utf-8"):
            record = json.loads(line)
            values[(record["case"], record["stage"])] = record
    return values


def ms(record, key):
    value = record.get(key)
    if isinstance(value, dict):
        value = value.get("median_ns_per_row")
    return value / 1e6 if isinstance(value, (int, float)) else None


before, after = load(sys.argv[1]), load(sys.argv[2])
min_change = float(sys.argv[sys.argv.index("--min-change") + 1]) if "--min-change" in sys.argv else 1.2
rows = []
for key in sorted(after):
    old, new = ms(before.get(key, {}), "codon"), ms(after[key], "codon")
    if old and new and old / new >= min_change:
        rows.append((f"{key[0]} {key[1]}", [old, new, ms(after[key], "cpython_port"), ms(after[key], "cpython_verbatim")]))

SERIES = [("Codon, before", "#9ec5ef"), ("Codon, after", "#2a78d6"), ("CPython, port", "#eb6834"),
          ("CPython, published code + libraries", "#1baf7a")]
fig, ax = plt.subplots(figsize=(10, 0.55 * len(rows) + 1.6), facecolor="#fcfcfb")
ax.set_facecolor("#fcfcfb")
height = 0.2
for offset, (name, color) in enumerate(SERIES):
    ys = [i + (offset - 1.5) * (height + 0.01) for i, (_, v) in enumerate(rows) if v[offset]]
    xs = [v[offset] for _, v in rows if v[offset]]
    ax.barh(ys, xs, height=height, color=color, edgecolor="#fcfcfb", linewidth=1)
ax.set_xscale("log")
ax.set_yticks(range(len(rows)))
ax.set_yticklabels([label for label, _ in rows], fontsize=9, color="#0b0b0b")
ax.invert_yaxis()
ax.grid(axis="x", color="#e4e3df", linewidth=0.8)
ax.set_axisbelow(True)
for side in ("top", "right", "left"):
    ax.spines[side].set_visible(False)
ax.spines["bottom"].set_color("#c3c2b7")
ax.tick_params(axis="x", colors="#52514e", labelsize=8)
ax.tick_params(axis="y", length=0)
ax.set_xlabel("ms per row (log)", color="#52514e", fontsize=9)
fig.legend(handles=[Patch(color=c, label=n) for n, c in SERIES], loc="upper left", bbox_to_anchor=(0.01, 0.995), ncol=4,
           frameon=False, fontsize=9)
fig.suptitle("Pre/post UDFs with large arrays: Codon before and after the gather and memory fixes", x=0.01, y=1.04,
             ha="left", color="#0b0b0b", fontsize=12)
fig.tight_layout()
fig.savefig(sys.argv[3], dpi=150, bbox_inches="tight")
