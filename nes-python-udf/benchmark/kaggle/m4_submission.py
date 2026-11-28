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
Usage: python3 m4_submission.py RESULT.csv GAME_PLAY VIEW OUT.csv"""

import csv
import sys

result, game_play, view, out = sys.argv[1:5]
rows = []
with open(result) as f:
    reader = csv.reader(f)
    next(reader)  # the schema line
    for frame, label, left, width, top, height in reader:
        rows.append((int(frame), label, int(left), int(width), int(top), int(height)))
rows.sort(key=lambda r: r[0])
with open(out, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["video_frame", "label", "left", "width", "top", "height"])
    for frame, label, left, width, top, height in rows:
        writer.writerow([f"{game_play}_{view}_{frame}", label, left, width, top, height])
print(f"{len(rows)} rows -> {out}")
