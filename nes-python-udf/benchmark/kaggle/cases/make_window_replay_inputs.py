"""Writes the inputs file of window_replay.py (generated/, not in git) from the per-frame dump of M4_DUMP_INPUTS=1: the
frames FIRST..LAST packed as one base64 row.
Usage: python3 make_window_replay_inputs.py INPUTS.csv FIRST LAST"""

import base64
import csv
import json
import os
import struct
import sys

path, first, last = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
csv.field_size_limit(1 << 30)
rows = {}
with open(path) as source:
    reader = csv.reader(source)
    next(reader)
    for row in reader:
        if first <= int(row[0]) <= last:
            rows[int(row[0])] = [bytes.fromhex(x) for x in row[1:6]]
packed = bytearray()
for fno in sorted(rows):
    packed += struct.pack("<i", fno)
    for value in rows[fno]:
        packed += struct.pack("<i", len(value)) + value
out_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "generated")
os.makedirs(out_dir, exist_ok=True)
with open(os.path.join(out_dir, "window_replay_inputs.jsonl"), "w") as out:
    out.write(json.dumps([{"b64": base64.b64encode(bytes(packed)).decode()}]) + "\n")
print(f"{len(rows)} frames, {len(packed)} bytes")
