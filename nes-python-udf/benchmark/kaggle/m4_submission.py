# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Milestone M4: turns the result file of a generated M4 systest (sub_frame, label, box_left, box_width, box_top,
box_height) into a submission of the competition (video_frame, label, left, width, top, height).
With M4_STITCHED=DIR (stitch_inputs.py), the frame number gives the segment and the frame in its video (SEGMENT_FRAMES per
segment); OUT.csv gets the first loop, OUT.loopK.csv loop K (the same videos again).
Usage: python3 m4_submission.py RESULT.csv GAME_PLAY VIEW OUT.csv"""

import csv
import os
import sys

SEGMENT_FRAMES = 120000  # as stitch_inputs.py

result, game_play, view, out = sys.argv[1:5]
rows = []
with open(result) as f:
    reader = csv.reader(f)
    next(reader)  # the schema line
    for frame, label, left, width, top, height in reader:
        rows.append((int(frame), label, int(left), int(width), int(top), int(height)))
rows.sort(key=lambda r: r[0])
header = ["video_frame", "label", "left", "width", "top", "height"]
stitched = os.environ.get("M4_STITCHED")
if stitched:
    segments = {int(r[0]): r for r in csv.reader(open(f"{stitched}/segments.csv"))}
    videos = len({(r[1], r[2]) for r in segments.values()})
    per_loop = {}
    for frame, label, left, width, top, height in rows:
        seg, local = divmod(frame, SEGMENT_FRAMES)
        _, seg_game_play, seg_view, _, _, _ = segments[seg]
        per_loop.setdefault(seg // videos, []).append([f"{seg_game_play}_{seg_view}_{local}", label, left, width, top, height])
    for loop, loop_rows in sorted(per_loop.items()):
        path = out if loop == 0 else f"{out[:-4]}.loop{loop}.csv"
        with open(path, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(loop_rows)
        print(f"{len(loop_rows)} rows -> {path}")
else:
    with open(out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        for frame, label, left, width, top, height in rows:
            writer.writerow([f"{game_play}_{view}_{frame}", label, left, width, top, height])
    print(f"{len(rows)} rows -> {out}")
