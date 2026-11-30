# /// script
# requires-python = ">=3.12"
# dependencies = ["imageio-ffmpeg", "numpy", "pillow"]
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

"""Milestone M4: draws a submission (video_frame, label, left, width, top, height) onto its video. Each box gets its player
label; with the training labels, a box is green if its label equals the label of the ground-truth box it overlaps most (IoU
above 0.35, as the competition's scorer), red if the label differs, and gray without a ground-truth box. A banner shows the
frame and the share of correct labels so far. Writes OUT.mp4 (H.264) and OUT.png (frame STILL, default the middle frame).
Usage: uv run render_m4_output.py VIDEO.mp4 SUBMISSION.csv TRAIN_LABELS.csv OUT [STILL]"""

import collections
import csv
import os
import subprocess
import sys

import imageio_ffmpeg
import numpy as np
from PIL import Image, ImageDraw, ImageFont

video, submission, labels_csv, out = sys.argv[1:5]
name = os.path.basename(video)[:-4]
boxes = collections.defaultdict(list)
for row in csv.DictReader(open(submission)):
    if row["video_frame"].rsplit("_", 1)[0] == name:
        boxes[int(row["video_frame"].rsplit("_", 1)[1])].append(
            (row["label"], int(row["left"]), int(row["top"]), int(row["width"]), int(row["height"])))
truth = collections.defaultdict(list)
for row in csv.DictReader(open(labels_csv)):
    if row["video"] == name + ".mp4":
        truth[int(row["frame"])].append((row["label"], int(row["left"]), int(row["top"]), int(row["width"]), int(row["height"])))


def iou(a, b):
    ax0, ay0, ax1, ay1 = a[1], a[2], a[1] + a[3], a[2] + a[4]
    bx0, by0, bx1, by1 = b[1], b[2], b[1] + b[3], b[2] + b[4]
    w, h = max(0, min(ax1, bx1) - max(ax0, bx0)), max(0, min(ay1, by1) - max(ay0, by0))
    inter = w * h
    return inter / (a[3] * a[4] + b[3] * b[4] - inter) if inter else 0.0


def font(size):
    for path in ("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf"):
        if os.path.exists(path):
            return ImageFont.truetype(path, size)
    return ImageFont.load_default(size)


small, large = font(11), font(18)
green, red, gray = (60, 200, 90), (235, 70, 60), (190, 190, 190)
reader = imageio_ffmpeg.read_frames(video, pix_fmt="rgb24")
meta = next(reader)
width, height = meta["size"]
writer = imageio_ffmpeg.write_frames(f"{out}.mp4", (width, height), fps=meta["fps"], codec="libx264", quality=7,
                                     macro_block_size=8)
writer.send(None)
still = int(sys.argv[5]) if len(sys.argv) > 5 else None
correct = judged = 0
images = []
for index, raw in enumerate(reader, start=1):
    image = Image.fromarray(np.frombuffer(raw, np.uint8).reshape(height, width, 3).copy())
    draw = ImageDraw.Draw(image)
    for box in boxes.get(index, []):
        best = max(truth.get(index, []), key=lambda t: iou(box, t), default=None)
        if best is not None and iou(box, best) > 0.35:
            ok = best[0] == box[0]
            correct += ok
            judged += 1
            color = green if ok else red
        else:
            color = gray
        label, left, top, w, h = box
        draw.rectangle([left, top, left + w, top + h], outline=color, width=2)
        draw.text((left, top - 13), label, fill=color, font=small, stroke_width=2, stroke_fill=(0, 0, 0))
    share = f"{100 * correct / judged:.1f}% correct so far" if judged else ""
    draw.rectangle([0, 0, width, 30], fill=(0, 0, 0))
    draw.text((10, 5), f"{name}  frame {index}   {share}   green: right label, red: wrong label, gray: no ground truth",
              fill=(255, 255, 255), font=large)
    writer.send(np.asarray(image).tobytes())
    if still is None or index == still:
        images.append((index, image))
writer.close()
pick = images[len(images) // 2][1] if still is None else images[-1][1]
pick.save(f"{out}.png")
print(f"{out}.mp4 {out}.png; {correct} of {judged} matched boxes with the right label")
