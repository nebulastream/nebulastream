# /// script
# requires-python = "==3.9.*"
# dependencies = ["numpy==1.23.5", "pandas==1.3.5"]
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

"""Milestone M3: converts a recording of record_m3.py (pickled pandas objects) into an npz of plain arrays, per frame
f<frame>_<name>: the helmets (top, left, height, width, conf, bottom, right; float32), the mapper outputs (location,
simmat, teamvec), the frame's tracking (players, xy: the x and y columns that the notebook gives the registration) and
the labels before the reassignment (labels); and the submission (sub_frame, sub_left, sub_width, sub_top, sub_height,
sub_label). Usage: uv run convert_m3_record.py RECORD.pkl OUT.npz"""

import pickle
import sys

import numpy as np

record = pickle.load(open(sys.argv[1], "rb"))
tracking = record["tracking"]
out = {"frames": np.array(sorted(record["frames"]), dtype=np.int64), "view": np.array(record["view"])}
for frame, data in record["frames"].items():
    f = f"f{frame}"
    helmets = data["helmets"]
    for column in ("top", "left", "height", "width", "conf", "bottom", "right"):
        out[f"{f}_{column}"] = helmets[column].values.astype(np.float32)
    for key in ("location", "simmat", "teamvec"):
        if key in data:
            out[f"{f}_{key}"] = data[key]
    rows = tracking[tracking["frame"] == frame]
    out[f"{f}_players"] = np.array(rows["player"].values.tolist())
    out[f"{f}_xy"] = rows[["x", "y"]].values.astype(np.float64)
    if "tracker_add" in data:
        out[f"{f}_labels"] = np.array([str(p) for p in data["tracker_add"]["assigned_player"]])
submission = record["submission"]
out["sub_frame"] = submission["video_frame"].str.rsplit("_", n=1).str[1].astype(int).values
for column in ("left", "width", "top", "height"):
    out[f"sub_{column}"] = submission[column].values.astype(np.int64)
out["sub_label"] = np.array(submission["label"].values.tolist())
np.savez(sys.argv[2], **out)
print(f"{len(record['frames'])} frames, {len(submission)} submission rows, {len(record['draws'])} random calls")

# The same frames as one binary file for Codon (udfs/kaggle_frames.py reads it): per frame int32 frame, n (helmets),
# m (players); float32 top, left, height, width, conf, bottom, right (n each), location (2n), simmat (n*n), teamvec
# (128n); float64 xy (2m); m player names, each one length byte and ASCII.
with open(sys.argv[2].replace(".npz", ".bin"), "wb") as binary:
    for frame in out["frames"]:
        f = f"f{frame}"
        n = len(out[f"{f}_conf"])
        players = [str(p) for p in out[f"{f}_players"]]
        binary.write(np.array([frame, n, len(players)], dtype=np.int32).tobytes())
        for column in ("top", "left", "height", "width", "conf", "bottom", "right"):
            binary.write(out[f"{f}_{column}"].astype(np.float32).tobytes())
        for key, size in (("location", 2 * n), ("simmat", n * n), ("teamvec", 128 * n)):
            values = out.get(f"{f}_{key}", np.zeros(size, dtype=np.float32))
            binary.write(np.asarray(values, dtype=np.float32).reshape(-1).tobytes())
        binary.write(out[f"{f}_xy"].astype(np.float64).reshape(-1).tobytes())
        for p in players:
            binary.write(bytes([len(p)]) + p.encode("ascii"))
