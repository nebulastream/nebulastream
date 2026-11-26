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

"""End-to-end time per row in NES (INLINE Codon UDFs, port level) before and after the stock model exports: for each case,
the last record of an experiment before NEW and the record of NEW. Usage: uv run plot_exports.py RESULTS_DIR NEW OUT.png"""

import glob
import json
import re
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

results, new_experiment, out = sys.argv[1], sys.argv[2], sys.argv[3]
new_number = int(new_experiment[1:])


def records(path):
    for line in open(path, encoding="utf-8"):
        record = json.loads(line)
        if record.get("shape") == "e2e" and record.get("execution") == "INLINE" and record.get("seconds_per_row"):
            yield record


old, new = {}, {}
paths = sorted(glob.glob(f"{results}/E*-ml-e2e.jsonl"), key=lambda p: int(re.search(r"E(\d+)", p).group(1)))
for path in paths:
    number = int(re.search(r"E(\d+)", path).group(1))
    if number < new_number:
        for record in records(path):
            old[record["case"]] = record["seconds_per_row"] * 1000
    elif number == new_number:
        for record in records(path):
            new[record["case"]] = record["seconds_per_row"] * 1000

cases = sorted(set(old) & set(new), key=lambda c: old[c])
fig, ax = plt.subplots(figsize=(8, 0.55 * len(cases) + 1.4))
height = 0.38
positions = range(len(cases))
ax.barh([p + height / 2 for p in positions], [old[c] for c in cases], height - 0.04, color="#8a8f98",
        label="Export with NES wrapper (padded, one f32 vector)")
ax.barh([p - height / 2 for p in positions], [new[c] for c in cases], height - 0.04, color="#2a6fdb",
        label="Stock export (model's own tensors, no padding)")
for p, c in zip(positions, cases):
    ax.text(new[c] * 1.05, p - height / 2, f"{old[c] / new[c]:.1f}x", va="center", fontsize=8, color="#333333")
ax.set_yticks(list(positions), cases)
ax.set_xscale("log")
ax.set_xlabel("End-to-end time per row in NES (ms, log scale)")
ax.set_title("Model exports: wrapper vs. stock (Codon INLINE UDFs)")
ax.grid(axis="x", color="#e0e0e0", linewidth=0.6)
ax.set_axisbelow(True)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
ax.legend(loc="lower right", fontsize=8, frameon=False)
fig.tight_layout()
fig.savefig(out, dpi=150)
print("\n".join(f"{c}: {old[c]:.1f} -> {new[c]:.1f} ms" for c in cases))
