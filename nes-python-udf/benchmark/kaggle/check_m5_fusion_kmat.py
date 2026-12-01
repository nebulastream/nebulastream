# /// script
# requires-python = "==3.9.*"
# dependencies = ["numpy==1.23.5", "scipy==1.9.3", "pandas==1.3.5"]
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

"""Milestone M5, part 2 of the check of the ensemble fusion: K_mat's wbf_ensemble_reassign_player_label (Tracker.py,
unchanged, NumPy 1.23 as his environment) on the trackers' state of check_m5_fusion.py, against the port's fused boxes
and labels, frame by frame.
Usage: uv run check_m5_fusion_kmat.py DUMP.json"""

import importlib.util
import json
import sys
import types

import numpy as np

spec = importlib.util.spec_from_file_location("Tracker", "/data-ssd/lukas/kaggle-nfl/weights/model/Tracker.py")
tracker_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tracker_module)
dump = json.load(open(sys.argv[1]))
KEY = "gp_view_{}"


def make_tracker(state):
    trk = types.SimpleNamespace()
    trk.info = {int(t): {int(fr): p for fr, p in d.items()} for t, d in state["info"].items()}
    trk.weights = {int(t): {int(fr): w for fr, w in d.items()} for t, d in state["weights"].items()}
    trk.iou_weights = {int(t): {int(fr): w for fr, w in d.items()} for t, d in state["iou_weights"].items()}
    trk.box_to_id = {KEY.format(fr): ids for fr, ids in state["box_to_id"].items()}
    trk.box_history = {KEY.format(fr): np.array(b, dtype=np.float32).reshape(-1, 4) for fr, b in state["box_history"].items()}
    trk.box_history_conf = {KEY.format(fr): np.array(c, dtype=np.float32) for fr, c in state["box_history_conf"].items()}
    return trk


trackers = [make_tracker(s) for s in dump["trackers"]]
same = boxes_differ = labels_differ = 0
largest = 0.0
for entry in dump["frames"]:
    frame = entry["frame"]
    boxes, _, labels = tracker_module.wbf_ensemble_reassign_player_label(trackers, "gp", "view", frame)
    port_boxes = np.array(entry["boxes"], dtype=np.float32).reshape(-1, 4)
    # The fused rows come in the order of the Hungarian matching of the boxes, and pairs with IoU 0 (ties) differ
    # between SciPy 1.9 (his) and the port's; the row order does not change the result, so compare sorted pairs.
    kmat_pairs = sorted(zip(map(tuple, boxes.tolist()), list(labels)))
    port_pairs = sorted(zip(map(tuple, port_boxes.tolist()), entry["labels"]))
    boxes = np.array([b for b, _ in kmat_pairs], dtype=boxes.dtype).reshape(-1, 4)
    port_boxes = np.array([b for b, _ in port_pairs], dtype=np.float32).reshape(-1, 4)
    labels = [p for _, p in kmat_pairs]
    entry["labels"] = [p for _, p in port_pairs]
    if list(labels) != entry["labels"]:
        labels_differ += 1
        if labels_differ <= 3:
            print(f"frame {frame}: labels differ\n  K_mat {list(labels)}\n  port  {entry['labels']}")
        continue
    diff = float(np.max(np.abs(boxes.astype(np.float64) - port_boxes))) if len(port_boxes) else 0.0
    largest = max(largest, diff)
    if diff == 0.0 and boxes.dtype == np.float32:
        same += 1
    else:
        boxes_differ += 1
        if boxes_differ <= 3:
            print(f"frame {frame}: boxes differ by {diff:.3e} (K_mat dtype {boxes.dtype})")
print(f"{len(dump['frames'])} frames: {same} identical, {boxes_differ} with other boxes (largest {largest:.3e}), "
      f"{labels_differ} with other labels")
