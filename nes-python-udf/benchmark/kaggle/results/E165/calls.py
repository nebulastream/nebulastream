# /// script
# dependencies = ["numpy"]
# ///
# E165: per model and UDF process operator, over the time of the run: calls per second, how long a call ran and how many were under way on average
# ("handoff call" events), and how many frames were in the query. Usage: calls.py TRACE.bin PLAN [SECONDS_PER_BIN]
import re, struct, sys
import numpy as np

width = float(sys.argv[3]) if len(sys.argv) > 3 else 15
data = memoryview(open(sys.argv[1], "rb").read())
at = 96; (count,) = struct.unpack_from("<H", data, at); at += 2; types = {}
for _ in range(count):
    ident, length = struct.unpack_from("<HH", data, at); at += 4
    name = bytes(data[at:at + length]).decode(); at += length
    _, size, fields = struct.unpack_from("<BIH", data, at); at += 7; offsets = {}
    for _ in range(fields):
        (length,) = struct.unpack_from("<H", data, at); at += 2
        field = bytes(data[at:at + length]).decode(); at += length; offsets[field] = struct.unpack_from("<BI", data, at)[1]; at += 5
    types[ident] = (name, size, offsets)
calls, sent, taken, returned = {}, {}, {}, {}
while at < len(data):
    _, length = struct.unpack_from("<HI", data, at); at += 6; end = at + length
    while at < end:
        ident, kind, time = struct.unpack_from("<HBQ", data, at); at += 11
        name, size, o = types[ident]
        if name.startswith("handoff"):
            get = lambda f: struct.unpack_from("<Q", data, at + o[f])[0]
            if name == "handoff call": calls.setdefault(get("channel"), []).append((get("submitted"), get("began"), get("ended"), time))
            elif name == "handoff send": sent.setdefault(get("channel"), []).append(time)
            elif name == "handoff take": taken.setdefault(get("channel"), []).append(time)
        at += size


def tag(text):
    h = 0xcbf29ce484222325
    for b in text.encode(): h = ((h ^ b) * 0x100000001b3) % 2**64
    return h


start = min(c[0][0] for c in map(sorted, calls.values()))
for line in open(sys.argv[2]):
    m = re.match(r"pipeline (\d+) - (PythonProcess|Inference)Sink\(channelId: ([\w-]+)\)", line)
    if not m or tag(m[3]) not in calls: continue
    c = (np.array(sorted(calls[tag(m[3])]), dtype=np.float64) - start) / 1e9
    bins = ((c[:, 0]) // width).astype(int)
    print(f"P{m[1]} {'model' if m[2] == 'Inference' else 'UDF  '}")
    for label, f in (("calls/s", lambda p: len(p) / width), ("run ms", lambda p: 1e3 * np.mean(p[:, 2] - p[:, 1])),
                     ("in flight", lambda p: np.sum(p[:, 3] - p[:, 0]) / width)):
        print(f"   {label:10}" + "".join(f"{f(c[bins == b]):7.1f}" if (bins == b).any() else "      -" for b in range(bins.max() + 1)))
