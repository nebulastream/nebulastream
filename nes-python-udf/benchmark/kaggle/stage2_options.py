# /// script
# requires-python = ">=3.12"
# dependencies = ["matplotlib", "numpy"]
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

"""Milestone M4: the stage-2 input sizes of the videos (stage2_sizes.sh) and what fixed det2 input sizes would cost.
Fits the memory of one det2 after inferences at one size as a + b * megapixels, for dynamic shapes and for a model compiled
for that size (det2_static.py output). Per video and concurrent inference, it then compares:
- dynamic shapes (as now): the model grows to the largest size of the video;
- one static size, the largest of the video: every frame is padded to it;
- size classes: frames are padded to the next class; one static model per class that the video uses, and every concurrent
  inference holds all of them;
- size classes with a pool per class: as before, but each class has its own streams, as many as its share of the padded
  pixels (one inference source per class); a concurrent inference then holds one class only.
The det2 compute is taken as proportional to the pixels (det2_static.py: the time per inference grows with the pixels).
Writes the distribution chart, the options chart and a CSV table.
Usage: uv run stage2_options.py DET2_STATIC.txt SIZES_DIR OUT_PREFIX [CLASS_FACTOR]"""

import csv
import glob
import math
import os
import re
import sys

import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt

static_txt, sizes_dir, prefix = sys.argv[1:4]
factor = float(sys.argv[4]) if len(sys.argv) > 4 else 1.25

points = {"dynamic": [], "static": []}
for mode, h, w, value in re.findall(r"(dynamic|static) (\d+)x(\d+): after \d+ inferences RSS ([\d.]+) GiB", open(static_txt).read()):
    points[mode].append((int(h) * int(w) / 1e6, float(value)))
fit = {mode: np.polyfit([p for p, _ in values], [m for _, m in values], 1) for mode, values in points.items()}
memory = {mode: (lambda mpx, coefficients=coefficients: coefficients[1] + coefficients[0] * mpx) for mode, coefficients in fit.items()}
for mode, (slope, intercept) in fit.items():
    print(f"fit {mode}: {intercept:.2f} GiB + {slope:.3f} GiB per megapixel")

# Size classes: heights from 512 up by `factor`, in multiples of 64; the width of a class follows from the 720:1280 frame.
classes = []
h = 512.0
while h < 4096:
    ch = 64 * math.ceil(h / 64)
    classes.append((ch, 64 * math.ceil(ch * 1280 / 720 / 64)))
    h *= factor


def class_of(fh, fw):
    return next(c for c in classes if c[0] >= fh and c[1] >= fw)


videos = []
for path in sorted(glob.glob(os.path.join(sizes_dir, "*.csv"))):
    rows = [(int(r["h"]), int(r["w"])) for r in csv.DictReader(open(path))]
    mpx = np.array([fh * fw / 1e6 for fh, fw in rows])
    used = sorted({class_of(fh, fw) for fh, fw in rows})
    padded = np.array([np.prod(class_of(fh, fw)) / 1e6 for fh, fw in rows])
    name = os.path.basename(path)[:-4]
    videos.append({
        "video": name, "frames": len(rows), "mpx": mpx, "max": mpx.max(),
        "mem_dynamic": memory["dynamic"](mpx.max()),
        "mem_one": memory["static"](mpx.max()),
        "mem_classes": sum(memory["static"](c[0] * c[1] / 1e6) for c in used),
        "mem_pools": sum(memory["static"](c[0] * c[1] / 1e6) * sum(p for p, fc in zip(padded, (class_of(fh, fw) for fh, fw in rows)) if fc == c)
                         for c in used) / padded.sum(),
        "classes": len(used),
        "compute_one": len(rows) * mpx.max() / mpx.sum(),
        "compute_classes": padded.sum() / mpx.sum(),
    })
videos.sort(key=lambda v: v["max"])

with open(prefix + ".csv", "w") as out:
    out.write("video,frames,max_mpx,mean_mpx,mem_dynamic_gib,mem_one_size_gib,mem_classes_gib,mem_class_pools_gib,classes_used,compute_one_size,compute_classes\n")
    for v in videos:
        out.write(f"{v['video']},{v['frames']},{v['max']:.2f},{v['mpx'].mean():.2f},{v['mem_dynamic']:.2f},{v['mem_one']:.2f},"
                  f"{v['mem_classes']:.2f},{v['mem_pools']:.2f},{v['classes']},{v['compute_one']:.2f},{v['compute_classes']:.2f}\n")

ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"
colors = {"dynamic": "#2a78d6", "one": "#eb6834", "classes": "#1baf7a", "pools": "#eda100"}
labels = [v["video"].replace("_", " ", 2).replace("_", " ") for v in videos]


def style(ax):
    ax.tick_params(colors=muted, labelsize=8)
    ax.grid(axis="x", color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(grid)


# Distribution: one row per video, a box of the frames' megapixels.
fig, ax = plt.subplots(figsize=(8, 6.5), dpi=150)
ax.boxplot([v["mpx"] for v in videos], orientation="horizontal", widths=0.6, showfliers=True, patch_artist=True,
           boxprops={"facecolor": "#cfe0f5", "edgecolor": colors["dynamic"]}, medianprops={"color": colors["dynamic"], "linewidth": 2},
           whiskerprops={"color": muted}, capprops={"color": muted},
           flierprops={"marker": "o", "markersize": 2, "markerfacecolor": muted, "markeredgecolor": "none"})
ax.set_yticks(range(1, len(videos) + 1), labels, color=muted, fontsize=8)
ax.set_xlabel("det2 input size per frame (megapixels; 1216 × 2048 = 2.5)", color=muted, fontsize=9)
ax.set_title("Stage-2 input sizes per video (10 training plays)", color=ink, fontsize=11, loc="left")
style(ax)
fig.tight_layout()
fig.savefig(prefix + "_distribution.png")

# Options: memory per concurrent inference and det2 compute.
fig, (left, right) = plt.subplots(1, 2, figsize=(10, 6.5), dpi=150, sharey=True)
y = np.arange(len(videos))
bar = 0.2
for offset, key, label in ((-1.5 * bar, "dynamic", "Dynamic shapes (as now)"), (-0.5 * bar, "one", "One size: the video's largest"),
                           (0.5 * bar, "classes", f"Size classes (×{factor} in height), all in every stream"),
                           (1.5 * bar, "pools", "Size classes, one stream pool per class")):
    left.barh(y + offset, [v["mem_" + key] for v in videos], bar, color=colors[key], label=label)
left.set_yticks(y, labels, color=muted, fontsize=8)
left.set_xlabel("Memory of det2 per concurrent inference (GiB, estimated)", color=muted, fontsize=9)
left.legend(frameon=False, fontsize=8, labelcolor=ink, loc="lower right")
style(left)
for offset, key, colour in ((-bar / 2, "one", colors["one"]), (bar / 2, "classes", colors["classes"])):
    right.barh(y + offset, [v["compute_" + key] for v in videos], bar, color=colour,
               label="One size" if key == "one" else "Size classes (both variants)")
right.legend(frameon=False, fontsize=8, labelcolor=ink, loc="lower right")
right.axvline(1.0, color=colors["dynamic"], linewidth=1.5)
right.set_xlabel("det2 compute relative to dynamic shapes (padded pixels)", color=muted, fontsize=9)
style(right)
fig.suptitle("Fixed det2 input sizes: memory against compute", color=ink, fontsize=11, x=0.01, ha="left")
fig.tight_layout()
fig.savefig(prefix + "_options.png")

total = {key: sum(v["mem_" + key] for v in videos) / len(videos) for key in ("dynamic", "one", "classes", "pools")}
compute = {key: sum(v["compute_" + key] * v["mpx"].sum() for v in videos) / sum(v["mpx"].sum() for v in videos)
           for key in ("one", "classes")}
print(f"classes: {classes}")
print("mean memory per concurrent det2 (GiB): " + ", ".join(f"{k} {m:.2f}" for k, m in total.items()))
print("det2 compute over all videos relative to dynamic: " + ", ".join(f"{k} {c:.2f}" for k, c in compute.items()))
print(prefix + "_distribution.png", prefix + "_options.png", prefix + ".csv")
