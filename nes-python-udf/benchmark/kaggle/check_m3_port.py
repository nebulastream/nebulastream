# /// script
# requires-python = "==3.12.*"
# dependencies = ["numpy==2.2.6", "scipy==1.15.3"]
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

"""Milestone M3: runs the port of steps 3-5 (udfs/kaggle_tracking.py) in CPython on a converted recording
(convert_m3_record.py) and compares it with K_mat's code: the labels of every frame before the reassignment, and the
submission after it. NumPy 2, as Codon's numpy (NEP 50). Writes the port's submission as CSV for score_submission.py.
Usage: uv run check_m3_port.py RECORD.npz GAME_PLAY OUT.csv"""

import os
import sys
import time

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_tracking as kt  # noqa: E402

record = np.load(sys.argv[1])
game_play, out_csv = sys.argv[2], sys.argv[3]
view = str(record["view"])
state = kt.VideoState(view)
first_difference = None
same_frames = 0
start = time.time()
frames = [int(f) for f in record["frames"]]
for frame in frames:
    f = f"f{frame}"
    columns = [record[f"{f}_{c}"].copy() for c in ("top", "left", "height", "width", "conf", "bottom", "right")]
    n = len(columns[4])
    location = record[f"{f}_location"] if f"{f}_location" in record else np.zeros((n, 2), dtype=np.float32)
    teamvec = record[f"{f}_teamvec"] if f"{f}_teamvec" in record else np.zeros((n, 128), dtype=np.float32)
    simmat = record[f"{f}_simmat"] if f"{f}_simmat" in record else np.zeros((n, n), dtype=np.float32)
    helmets = kt.Helmets(*columns, location.reshape(n, 2), teamvec.reshape(n, 128), np.zeros(n))
    players = [str(p) for p in record[f"{f}_players"]]
    state.add_frame(frame, helmets, simmat.reshape(n, n), players, record[f"{f}_xy"])
    expected = [str(p) for p in record[f"{f}_labels"]]
    if state.pre_reassign[frame] == expected:
        same_frames += 1
    elif first_difference is None:
        first_difference = frame
        print(f"frame {frame}: port {state.pre_reassign[frame]}\n          K_mat {expected}")
rows = state.finish()
seconds = time.time() - start
expected_rows = sorted(zip(record["sub_frame"].tolist(), record["sub_left"].tolist(), record["sub_width"].tolist(),
                           record["sub_top"].tolist(), record["sub_height"].tolist(),
                           [str(x) for x in record["sub_label"]]))
port_rows = sorted(rows)
common = len(set(port_rows) & set(expected_rows))
with open(out_csv, "w") as out:
    out.write("video_frame,left,width,top,height,label\n")
    for frame, left, width, top, height, label in rows:
        out.write(f"{game_play}_{view}_{frame},{left},{width},{top},{height},{label}\n")
print(f"{len(frames)} frames in {seconds:.0f} s; labels before the reassignment equal in {same_frames} frames "
      f"(first difference: {first_difference})")
print(f"submission: port {len(port_rows)} rows, K_mat {len(expected_rows)} rows, {common} equal")
