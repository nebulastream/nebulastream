# /// script
# requires-python = "==3.12.*"
# dependencies = ["onnxruntime-gpu[cuda,cudnn]==1.22.0", "numpy", "opencv-python-headless", "pandas"]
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

"""Milestone M5: the evaluation frames for the accuracy of a stage-2 detector. PLAYS plays (both views) of the training
videos, FRAMES frames per video evenly spaced; per frame the RGB pixels, the stage-2 input size of the pipeline (det1 on the
CUDA provider, then stage2_hw of udfs/kaggle_detection.py) and the labelled helmet boxes of train_labels.csv (top, left,
bottom, right). The training videos have labels; the detectors may have seen them in training, so the absolute accuracy is
optimistic, but the comparison between variants of one detector holds.
Usage: uv run m5_eval_set.py DET1.onnx OUT.npz [PLAYS] [FRAMES] [FIRST_PLAY]"""

import os
import sys

import cv2
import numpy as np
import onnxruntime as ort
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_detection as kd  # noqa: E402

COMPETITION = "/data-ssd/lukas/kaggle-nfl/competition"
det1_path, out = sys.argv[1:3]
plays = int(sys.argv[3]) if len(sys.argv) > 3 else 6
per_video = int(sys.argv[4]) if len(sys.argv) > 4 else 20
first = int(sys.argv[5]) if len(sys.argv) > 5 else 0
ort.preload_dlls()
det1 = ort.InferenceSession(det1_path, providers=["CUDAExecutionProvider"])
labels = pd.read_csv(f"{COMPETITION}/train_labels.csv")
videos = sorted(os.listdir(f"{COMPETITION}/train"))
play_names = sorted({v.rsplit("_", 1)[0] for v in videos})
spread = play_names[first::max(1, len(play_names) // plays)][:plays]
frames, hws, names, boxes, counts = [], [], [], [], []
for play in spread:
    for view in ("Endzone", "Sideline"):
        video = f"{play}_{view}.mp4"
        capture = cv2.VideoCapture(f"{COMPETITION}/train/{video}")
        total = int(capture.get(cv2.CAP_PROP_FRAME_COUNT))
        wanted = set(np.linspace(1, total, per_video + 2).astype(int)[1:-1].tolist())
        by_frame = labels[labels.video == video].groupby("frame")
        index = 0
        while True:
            ok, image = capture.read()
            if not ok:
                break
            index += 1
            if index not in wanted or index not in by_frame.groups:
                continue
            rgb = cv2.cvtColor(image, cv2.COLOR_BGR2RGB)
            outputs = dict(zip([o.name for o in det1.get_outputs()], det1.run(None, {"frame": rgb[None]})))
            hw = np.frombuffer(kd.stage2_hw(outputs["boxes"].tobytes(), outputs["scores"].tobytes()), dtype=np.int32)
            rows = by_frame.get_group(index)
            frames.append(rgb)
            hws.append(hw)
            names.append(f"{play}_{view}_{index}")
            box = np.stack([rows.top, rows.left, rows.top + rows.height, rows.left + rows.width], axis=1).astype(np.float32)
            boxes.append(box)
            counts.append(len(box))
        print(f"{video}: {sum(1 for n in names if n.startswith(f'{play}_{view}_'))} frames, hw "
              f"{sorted({tuple(h) for h, n in zip(hws, names) if n.startswith(f'{play}_{view}_')})}", flush=True)
np.savez(out, frames=np.stack(frames), hw=np.stack(hws), names=np.array(names), boxes=np.concatenate(boxes),
         counts=np.array(counts))
print(f"{out}: {len(frames)} frames, {sum(counts)} labelled helmets")
