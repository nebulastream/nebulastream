# /// script
# dependencies = ["numpy"]
# ///
# E170: how the batches of the long UDFs go to their processes, from the "handoff call" events of a trace: for each operator with calls over a second,
# how many calls run at a time, and how long batches wait behind others in the same process. Usage: handoffs.py TRACE.bin
import struct, sys
import numpy as np
data = memoryview(open(sys.argv[1], "rb").read())
at = 96
(count,) = struct.unpack_from("<H", data, at); at += 2
types = {}
for _ in range(count):
    (ident, length) = struct.unpack_from("<HH", data, at); at += 4
    name = bytes(data[at:at + length]).decode(); at += length
    (_, size, fields) = struct.unpack_from("<BIH", data, at); at += 7
    offsets = {}
    for _ in range(fields):
        (length,) = struct.unpack_from("<H", data, at); at += 2
        field = bytes(data[at:at + length]).decode(); at += length
        offsets[field] = struct.unpack_from("<BI", data, at)[1]; at += 5
    types[ident] = (name, size, offsets)
calls = {}
while at < len(data):
    (_, length) = struct.unpack_from("<HI", data, at); at += 6
    end = at + length
    while at < end:
        (ident, kind, time) = struct.unpack_from("<HBQ", data, at); at += 11
        name, size, offsets = types[ident]
        if "submitted" in offsets and "lane" in offsets:
            calls.setdefault(struct.unpack_from("<Q", data, at + offsets["channel"])[0], []).append([struct.unpack_from("<Q", data, at + offsets[f])[0] for f in ("lane", "submitted", "began", "ended")])
        at += size
for channel, rows in calls.items():
    rows = np.array(sorted(rows, key=lambda r: r[2]), dtype=float); rows[:, 1:] /= 1e9
    run, wait = rows[:, 3] - rows[:, 2], rows[:, 2] - rows[:, 1]
    if np.percentile(run, 99) < 1: continue
    t0 = rows[0, 2]
    print(f"channel {channel}: {len(rows)} calls on {len(set(rows[:, 0]))} processes; run mean {run.mean():.2f} p50 {np.median(run):.2f} max {run.max():.2f} s; {np.mean(run < .01):.0%} under 10 ms; "
          f"wait mean {wait.mean():.2f} max {wait.max():.2f} s, {np.mean(wait > .1):.0%} over 0.1 s")
    for t in range(0, int(rows[-1, 3] - t0), 30):
        now = t0 + t; running = (rows[:, 2] <= now) & (rows[:, 3] > now); waiting = (rows[:, 1] <= now) & (rows[:, 2] > now)
        print(f"   {t:4} s: {running.sum():3} running on {len(set(rows[running, 0])):2} processes, {waiting.sum():3} sent and waiting on {len(set(rows[waiting, 0])):2} processes")
    for lane in sorted(set(rows[:, 0]))[:2]:
        mine = rows[rows[:, 0] == lane][40:60]
        print(f"   process {lane:.0f}:", " ".join(f"{s - t0:.2f}/{b - t0:.2f}/{e - b:.2f}" for _, s, b, e in mine))
