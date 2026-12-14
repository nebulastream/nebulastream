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

"""Bar chart of the reasons why Codon does not compile a UDF (classes of classify_compile_survey.py), stacked by UDF set.

Usage: uv run plot_compile_survey.py CLASSES.csv OUT.png
"""
import collections
import csv
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

GROUPS = {"Real-world": ["real"], "ML and Kaggle": ["ml", "kaggle"], "Synthetic and repros": ["synthetic", "repro"],
          "Systest": ["systest"]}
COLORS = ["#0072B2", "#D55E00", "#009E73", "#CC79A7"]
LABELS = {"third-party library": "Third-party library missing", "static typing": "Static typing",
          "stdlib module": "Stdlib module missing", "stdlib API": "Stdlib function missing", "syntax": "Syntax",
          "shim gap": "torch/scipy shim incomplete", "pandas UDF": "Vectorized pandas UDF",
          "external C function": "Runtime C function not exported", "framework API": "Framework name (PySpark)",
          "import in function": "Import inside function"}
rows = [r for r in csv.DictReader(open(sys.argv[1])) if r["class"] and r["class"] != "harness"]
counts = collections.Counter(r["class"] for r in rows)
order = [c for c, _ in counts.most_common()][::-1]
group_of = {s: g for g, sets in GROUPS.items() for s in sets}
fig, ax = plt.subplots(figsize=(11, 6), dpi=110)
left = [0] * len(order)
for (group, _), color in zip(GROUPS.items(), COLORS):
    values = [sum(1 for r in rows if r["class"] == c and group_of[r["set"]] == group) for c in order]
    ax.barh([LABELS[c] for c in order], values, left=left, color=color, label=group, height=0.62,
            edgecolor="white", linewidth=1.5)
    left = [a + b for a, b in zip(left, values)]
for y, total in enumerate(left):
    ax.text(total + 0.8, y, str(total), va="center", fontsize=10, color="#333333")
ax.set_xlabel("UDFs that Codon does not compile")
ax.set_title(f"Why Codon does not compile a UDF ({len(rows)} of {sum(1 for _ in csv.DictReader(open(sys.argv[1])))} UDFs)",
             loc="left", fontsize=13)
ax.spines[["top", "right"]].set_visible(False)
ax.grid(axis="x", color="#e5e5e5"); ax.set_axisbelow(True)
ax.legend(frameon=False, loc="lower right")
fig.tight_layout()
fig.savefig(sys.argv[2])
