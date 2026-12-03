# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# /// script
# requires-python = ">=3.12"
# dependencies = ["matplotlib"]
# ///
"""Chart of a performance regression run: new time / old time of every measured UDF or query, one row per experiment group.
Usage: uv run regression_plot.py OUTPUT.png (the groups and their result files are in GROUPS)."""
import math
import os
import statistics
import sys
import tempfile

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import compare_experiments as ce

OLD_E2E = "E134-ml-e2e,E136-ml-e2e,E140-ml-e2e,E146-ml-e2e,E148-ml-e2e,E149-ml-e2e"
GROUPS = [  # label, old files, new files, index in values() (1: time per row, 2: compile time), text in the key[, text in the old record[, texts not in the key]]
    ("UDFBench with Codon, UDF alone", "E87-udfbench-py", "E153-udfbench-py", 1, ""),
    ("UDFBench with Codon, in queries", "E76-codon,E77-codon", "E153-nes-codon", 1, ""),
    ("UDFBench with Numba, UDF alone", "E78-runner", "E152-runner-numba", 1, "", "\"compiler\": \"Numba\""),
    ("UDFBench with Numba, in queries", "E76-numba", "E152-nes-numba", 1, ""),
    ("UDF processes (shared memory)", "E57,E52", "E152-shared", 1, "", "", ("no UDF", "break only")),
    ("ML pre and post UDFs with Codon", "E138-ml-bench", "E152-ml-bench", 1, ""),
    ("ML pipelines with the model, end to end", OLD_E2E, "E152-ml-e2e,E153-ml-e2e,E153r1-ml-e2e,E153r2-ml-e2e", 1, " e2e "),
    ("Compile time: UDFBench with Codon", "E76-codon,E77-codon", "E153-nes-codon", 2, ""),
    ("Compile time: ML UDFs with Codon", "E138-ml-bench", "E152-ml-bench", 2, ""),
]
BLUE, RED, GRAY, INK = "#2a78d6", "#e34948", "#c3c2b7", "#0b0b0b"
figure, axes = plt.subplots(figsize=(10, 5.6), dpi=170)
figure.patch.set_facecolor("#fcfcfb"); axes.set_facecolor("#fcfcfb")
for row, (label, old, new, index, wanted, *rest) in enumerate(GROUPS):
    line_filter, excluded = (rest + ["", ""])[:2]
    if line_filter:  # the old file has records of two compilers
        with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as file:
            file.writelines(line for line in open(os.path.join(ce.RESULTS, old + ".jsonl"), encoding="utf-8") if line_filter in line)
        old = file.name
    a, b = ce.read(old), ce.read(new)
    points = []
    for key in sorted(a.keys() & b.keys()):
        x, y = ce.median(a[key], index), ce.median(b[key], index)
        if wanted in key and not any(text in key for text in excluded) and x and y and x > 0 and y > 0:
            points.append((y / x, key))
    points.sort()
    print(label, len(points), "geomean", round(math.exp(statistics.fmean(math.log(p[0]) for p in points)), 3), points[0], points[-1])
    for i, (ratio, key) in enumerate(points):
        axes.plot(min(max(ratio, 0.4), 3.2), row + ((i * 7) % 11 - 5) / 22, "o", ms=6, color=RED if ratio > 1.25 else BLUE,
                  mec="#fcfcfb", mew=0.8, alpha=0.85, zorder=3)
        if ratio > 1.4 and index == 1:
            name = key.split("/")[-1].split(" ")[0]
            axes.annotate(name, (ratio, row + ((i * 7) % 11 - 5) / 22), xytext=(-6 if ratio < 1.6 else 6, 0), textcoords="offset points",
                          ha="right" if ratio < 1.6 else "left", fontsize=8, va="center", color="#52514e")
    middle = statistics.median(p[0] for p in points)
    axes.plot([middle, middle], [row - 0.36, row + 0.36], color=INK, lw=2, zorder=4)
axes.axvline(1, color="#8a8880", lw=1, zorder=1)
axes.set_xscale("log"); axes.set_xlim(0.38, 3.6)
axes.set_xticks([0.5, 0.75, 1, 1.5, 2, 3], ["0.5x", "0.75x", "1x", "1.5x", "2x", "3x"]); axes.minorticks_off()
axes.set_yticks(range(len(GROUPS)), [g[0] for g in GROUPS]); axes.invert_yaxis()
axes.grid(axis="x", color="#e1e0d9", lw=0.8); axes.set_axisbelow(True); axes.tick_params(length=0, colors="#52514e")
for side in axes.spines.values():
    side.set_visible(False)
axes.set_xlabel("time now / time in the earlier experiment   (left: faster now, right: slower now)", color="#52514e")
figure.suptitle("Python UDFs today against the earlier experiments", x=0.02, ha="left", fontsize=13, color=INK)
axes.set_title("Each dot is one UDF or query. The black line is the median of the group. Red: more than 1.25x slower.", loc="left",
               x=-0.44, fontsize=9, color="#52514e")
figure.tight_layout(); figure.savefig(sys.argv[1])
