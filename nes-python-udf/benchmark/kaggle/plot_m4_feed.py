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

"""Milestone M4: why the GPU is not fed faster. Left: time of the frames through the models on 57594_000923 Sideline per
step (trace4_noloop, trace10_trt_fp16, trace11_trt_fp16_noshrink, trace12_trt_fp16_noshrink_nommap). Right: the worker
threads' on-CPU time during the frames by the innermost function (perf, offcpu4.data, TensorRT FP16 without shrinking).
Usage: uv run plot_m4_feed.py OUT.png"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

steps = [("CUDA provider", 96), ("TensorRT FP16", 43), ("+ no GPU arena shrinking", 37), ("+ glibc keeps freed memory", 31)]
parts = [("memmove (copies)", 38.0, "#d9822b"), ("JIT code: queries, Codon UDFs", 34.1, "#2a78d6"),
         ("memset (zeroing)", 12.4, "#e8b27a"), ("munmap (returning memory)", 8.0, "#b5651d"), ("Other", 7.5, "#a8a69c")]
ink, muted, grid = "#2b2b2a", "#6b6b66", "#e4e3de"

fig, (left, right) = plt.subplots(1, 2, figsize=(11.5, 4.2), dpi=150, gridspec_kw={"width_ratios": [1.15, 1]})
for row, (name, seconds) in enumerate(steps):
    left.barh(row, seconds, color="#2a78d6" if row else "#a8a69c", height=0.6)
    left.text(seconds + 1.5, row, f"{seconds} s ({509 / seconds:.1f} frames/s)", va="center", fontsize=8, color=ink)
left.set_yticks(range(len(steps)), [s[0] for s in steps], fontsize=9, color=muted)
left.invert_yaxis()
left.set_xlim(0, 125)
left.set_xlabel("Seconds for the 509 frames through det1, det2 and the mapper", fontsize=8, color=muted)
left.set_title("Each step shortens the frame phase", fontsize=10, color=ink, loc="left")

start = 0
for name, share, color in parts:
    right.barh(0, share, left=start, color=color, height=0.5, edgecolor="white", linewidth=2)
    right.text(start + share / 2, 0, f"{share:.0f} %", ha="center", va="center", fontsize=8, color="white")
    start += share
right.set_xlim(0, 100)
right.set_yticks([])
right.set_xlabel("Share of the worker threads' CPU time during the frames (%)", fontsize=8, color=muted)
right.set_title("Workers mostly move and clear memory", fontsize=10, color=ink, loc="left")
right.legend(handles=[matplotlib.patches.Patch(color=c, label=n) for n, _, c in parts], frameon=False, fontsize=7,
             labelcolor=ink, loc="upper center", bbox_to_anchor=(0.5, -0.25), ncol=2)
for ax in (left, right):
    ax.tick_params(colors=muted, labelsize=8)
    ax.grid(axis="x", color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(grid)
fig.tight_layout()
fig.savefig(sys.argv[1])
print(sys.argv[1])
