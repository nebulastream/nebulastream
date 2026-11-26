# /// script
# dependencies = ["pandas"]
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

"""Splits the player tracking CSV of the NFL helmet assignment competition into one file per play, sorted by time, for
NES sources (event time needs the rows of a source in time order; the competition file is sorted by player).

Columns: play (gameKey * 1000000 + playID), player, time (ISO string, as in the competition), x, y, event ('none'
for an empty event). The values are not changed otherwise. Usage: uv run prepare_tracking.py TRACKING.csv OUT_DIR"""

import os
import sys

import pandas as pd

source, out_dir = sys.argv[1], sys.argv[2]
os.makedirs(out_dir, exist_ok=True)
tracking = pd.read_csv(source, dtype={"time": str})
tracking["play"] = tracking["gameKey"] * 1000000 + tracking["playID"]
tracking["event"] = tracking["event"].fillna("none")
tracking["sort_time"] = pd.to_datetime(tracking["time"])
for play, rows in tracking.groupby("play"):
    rows = rows.sort_values(["sort_time", "player"], kind="stable")
    path = os.path.join(out_dir, f"{play}.csv")
    rows[["play", "player", "time", "x", "y", "event"]].to_csv(path, index=False, header=False, float_format="%.17g")
print(f"{tracking['play'].nunique()} plays written to {out_dir}")
