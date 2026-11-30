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

"""Milestone M4: steps 3-5 (udfs/kaggle_tracking.py, CPython) on a converted recording, sequentially and in chunks: each
chunk of C frames is processed from a fresh state after W warm-up frames before it (the frames of the previous chunk),
with its own random seed, and gives the submission rows of its C frames only. Writes one submission CSV per variant
(OUT_DIR/<variant>.csv) and prints, per variant, the time, and against the sequential run the frames with equal labels
before the reassignment and the equal submission rows. Variants run in parallel processes.
A variant 0:SEED is the sequential run with another random seed (the spread of the random numbers alone).
Usage: uv run chunk_steps345.py RECORD.npz GAME_PLAY OUT_DIR [C:W ...]   (default 60:10 60:20 60:30 30:20 120:30)"""

import multiprocessing
import os
import sys
import time

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_tracking as kt  # noqa: E402

record_path, game_play, out_dir = sys.argv[1:4]
variants = [tuple(int(x) for x in v.split(":")) for v in sys.argv[4:]] or [(60, 10), (60, 20), (60, 30), (30, 20), (120, 30)]


def frame_inputs(record, frame):
    f = f"f{frame}"
    columns = [record[f"{f}_{c}"].copy() for c in ("top", "left", "height", "width", "conf", "bottom", "right")]
    n = len(columns[4])
    location = record[f"{f}_location"] if f"{f}_location" in record else np.zeros((n, 2), dtype=np.float32)
    teamvec = record[f"{f}_teamvec"] if f"{f}_teamvec" in record else np.zeros((n, 128), dtype=np.float32)
    simmat = record[f"{f}_simmat"] if f"{f}_simmat" in record else np.zeros((n, n), dtype=np.float32)
    helmets = kt.Helmets(*columns, location.reshape(n, 2), teamvec.reshape(n, 128), np.zeros(n))
    return helmets, simmat.reshape(n, n), [str(p) for p in record[f"{f}_players"]], record[f"{f}_xy"]


def rows_of(state, frames):
    """VideoState.finish for the given frames only."""
    rows = []
    for frame in frames:
        boxes, labels = state.tracker.reassign(frame)
        seen = set()
        for i in range(len(boxes)):
            b = boxes[i]
            key = (int(np.rint(float(b[1]))), int(np.rint(float(b[3] - b[1]))), int(np.rint(float(b[0]))),
                   int(np.rint(float(b[2] - b[0]))))
            if key in seen:
                continue
            seen.add(key)
            rows.append((frame, key[0], key[1], key[2], key[3], labels[i]))
    return rows


def run(variant):
    record = np.load(record_path)
    view = str(record["view"])
    frames = [int(f) for f in record["frames"]]
    started = time.time()
    labels, rows = {}, []
    if variant is None or variant[0] == 0:
        chunks = [(0, 0, len(frames))]
    else:
        size, warm = variant
        chunks = [(max(0, s - warm), s, min(len(frames), s + size)) for s in range(0, len(frames), size)]
    for index, (first, begin, end) in enumerate(chunks):
        if variant is None:
            state = kt.VideoState(view)
        elif variant[0] == 0:
            state = kt.VideoState(view, variant[1])
        else:
            state = kt.VideoState(view, 1000 + index)
        state.start_frame = frames[first]
        for frame in frames[first:end]:
            state.add_frame(frame, *frame_inputs(record, frame))
        for frame in frames[begin:end]:
            labels[frame] = list(state.pre_reassign[frame])
        if variant is None or variant[0] == 0:
            rows = state.finish()
        else:
            rows += rows_of(state, frames[begin:end])
    seconds = time.time() - started
    if variant is None:
        name = "sequential"
    elif variant[0] == 0:
        name = f"sequential_seed{variant[1]}"
    else:
        name = f"chunks_C{variant[0]}_W{variant[1]}"
    with open(os.path.join(out_dir, f"{name}.csv"), "w") as out:
        out.write("video_frame,left,width,top,height,label\n")
        for frame, left, width, top, height, label in rows:
            out.write(f"{game_play}_{view}_{frame},{left},{width},{top},{height},{label}\n")
    return name, seconds, labels, rows


if __name__ == "__main__":
    os.makedirs(out_dir, exist_ok=True)
    with multiprocessing.Pool(len(variants) + 1) as pool:
        results = pool.map(run, [None] + variants)
    base_name, base_seconds, base_labels, base_rows = results[0]
    print(f"{base_name}: {base_seconds:.0f} s, {len(base_rows)} rows")
    for name, seconds, labels, rows in results[1:]:
        same = sum(1 for f, l in labels.items() if base_labels.get(f) == l)
        common = len(set(rows) & set(base_rows))
        print(f"{name}: {seconds:.0f} s; labels before the reassignment equal to the sequential run in {same} of {len(labels)} "
              f"frames; submission rows {len(rows)}, equal to the sequential run {common}", flush=True)
