# /// script
# requires-python = ">=3.12"
# dependencies = ["numpy>=2", "scipy"]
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

"""Milestone M5, part 1 of the check of the ensemble fusion: runs udfs/kaggle_tracking.EnsembleState (CPython, NumPy 2 as
Codon's numpy) on N variants of a converted M3 recording (convert_m3_record.py): variant 0 is the recording, the others
move each box by up to JITTER pixels, scale its confidence and drop boxes with probability DROP (seeded). Writes the
trackers' state per frame (what wbf_ensemble_reassign_player_label reads) and the port's fused boxes and labels as JSON,
for check_m5_fusion_kmat.py (K_mat's Tracker.py with NumPy 1).
Usage: uv run check_m5_fusion.py RECORD.npz N OUT.json [JITTER] [DROP]"""

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_tracking as kt  # noqa: E402

record = np.load(sys.argv[1])
count, out = int(sys.argv[2]), sys.argv[3]
jitter = float(sys.argv[4]) if len(sys.argv) > 4 else 2.0
drop = float(sys.argv[5]) if len(sys.argv) > 5 else 0.05
view = str(record["view"])
state = kt.EnsembleState(view, count)
rng = np.random.default_rng(5)
frames = [int(f) for f in record["frames"]]
for frame in frames:
    f = f"f{frame}"
    base = [record[f"{f}_{c}"].copy() for c in ("top", "left", "height", "width", "conf", "bottom", "right")]
    n = len(base[4])
    location = record[f"{f}_location"] if f"{f}_location" in record else np.zeros((n, 2), dtype=np.float32)
    teamvec = record[f"{f}_teamvec"] if f"{f}_teamvec" in record else np.zeros((n, 128), dtype=np.float32)
    simmat = record[f"{f}_simmat"] if f"{f}_simmat" in record else np.zeros((n, n), dtype=np.float32)
    helmets, simmats = [], []
    for m in range(count):
        keep = np.arange(n) if m == 0 else np.flatnonzero(rng.random(n) >= drop)
        if len(keep) < 2:
            keep = np.arange(n)
        top, left, height, width, conf = (c[keep].copy() for c in base[:5])
        if m > 0:
            top = (top + rng.uniform(-jitter, jitter, len(keep))).astype(np.float32)
            left = (left + rng.uniform(-jitter, jitter, len(keep))).astype(np.float32)
            height = (height * rng.uniform(0.9, 1.1, len(keep))).astype(np.float32)
            width = (width * rng.uniform(0.9, 1.1, len(keep))).astype(np.float32)
            conf = np.clip(conf * rng.uniform(0.7, 1.3, len(keep)), 0, 1).astype(np.float32)
        bottom = (top + height).astype(np.float32)
        right = (left + width).astype(np.float32)
        k = len(keep)
        helmets.append(kt.Helmets(top, left, height, width, conf, bottom, right, location.reshape(n, 2)[keep].copy(),
                                  teamvec.reshape(n, 128)[keep].copy(), np.zeros(k)))
        simmats.append(simmat.reshape(n, n)[np.ix_(keep, keep)].copy())
    players = [str(p) for p in record[f"{f}_players"]]
    state.add_frame(frame, helmets, simmats, players, record[f"{f}_xy"])

trackers = [s.tracker for s in state.states]
dump = {"frames": [], "trackers": []}
for trk in trackers:
    dump["trackers"].append({
        "info": {str(t): {str(fr): p for fr, p in d.items()} for t, d in trk.info.items()},
        "weights": {str(t): {str(fr): float(w) for fr, w in d.items()} for t, d in trk.weights.items()},
        "iou_weights": {str(t): {str(fr): float(w) for fr, w in d.items()} for t, d in trk.iou_weights.items()},
        "box_to_id": {str(fr): [int(x) for x in ids] for fr, ids in trk.box_to_id.items()},
        # box_history and box_history_conf before the fusion (the fusion writes into the first tracker's boxes)
        "box_history": {str(fr): [[float(v) for v in row] for row in b] for fr, b in trk.box_history.items()},
        "box_history_conf": {str(fr): [float(v) for v in c] for fr, c in trk.box_history_conf.items()},
    })
for frame in range(frames[0], frames[-1] + 1):
    boxes, labels = kt.ensemble_reassign(trackers, frame)
    dump["frames"].append({"frame": frame, "boxes": [[float(v) for v in b] for b in boxes], "labels": list(labels)})
json.dump(dump, open(out, "w"))
print(f"{out}: {count} trackers, {len(dump['frames'])} frames, "
      f"{sum(len(f['labels']) for f in dump['frames'])} fused boxes")
