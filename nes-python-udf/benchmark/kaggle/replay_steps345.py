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

"""Milestone M4: replays steps 3-5 outside NES (CPython) on the per-frame inputs that M4_DUMP_INPUTS=1 wrote (the raw
result CSV of the query: fno and hex of helmets, location, simmat, teamvec, packed tracking). Runs kaggle_m4.run_video,
the function the aggregate assign_video calls, on the frames FIRST..LAST (a window) and prints the number of rows or the
error.
Usage: uv run replay_steps345.py INPUTS.csv VIEW FIRST LAST"""

import csv
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_m4  # noqa: E402

path, view, first, last = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
csv.field_size_limit(1 << 30)
frames = {}
with open(path) as source:
    reader = csv.reader(source)
    next(reader)
    for row in reader:
        fno = int(row[0])
        if first <= fno <= last:
            frames[fno] = [bytes.fromhex(x) for x in row[1:6]]
order = sorted(frames)
helmets, locations, simmats, teamvecs, trackings = ([frames[f][i] for f in order] for i in range(5))
try:
    rows = kaggle_m4.run_video(view, order, helmets, locations, simmats, teamvecs, trackings)
    print(f"frames {order[0]}-{order[-1]} ({len(order)}): {len(rows)} rows")
except Exception as error:  # noqa: BLE001
    print(f"frames {order[0]}-{order[-1]} ({len(order)}): {type(error).__name__}: {error}")
    raise
