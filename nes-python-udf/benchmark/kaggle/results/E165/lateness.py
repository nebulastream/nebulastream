# /// script
# dependencies = ["numpy", "av"]
# ///
# E165: how late the frames of the live video arrived at the query, from the "source fill" events of a trace. A frame that arrives late waited
# in the socket because the query did not read, and that wait is not in the latency of its chain. Usage: lateness.py TRACE.bin
import os, struct, sys
import av
import numpy as np

# The packets of the video are in decoding order, which differs from the order of the frames (B-frames). A frame is due when its packet is.
video = av.open(os.environ.get("VIDEO", "/data-ssd/lukas/kaggle-nfl/m4/stitched_24/stitched.mp4"))
pts = [p.pts for p in video.demux(video.streams.video[0]) if p.dts is not None]
packet_of = np.empty(len(pts) + 1); packet_of[0] = 0; packet_of[1:][:] = sorted(range(len(pts)), key=pts.__getitem__)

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
frames = {}
while at < len(data):
    (_, length) = struct.unpack_from("<HI", data, at); at += 6
    end = at + length
    while at < end:
        (ident, kind, time) = struct.unpack_from("<HBQ", data, at); at += 11
        name, size, offsets = types[ident]
        if name == "source fill" and kind == 1:
            origin, sequence, _ = struct.unpack_from("<QQQ", data, at + offsets["key"])
            (first,) = struct.unpack_from("<Q", data, at + offsets["firstData"])
            if first:
                frames.setdefault(origin, []).append((sequence, first / 1e9, time / 1e9))
        at += size
for origin, rows in frames.items():
    rows = np.array(sorted(rows))
    late = rows[:, 1] - packet_of[rows[:, 0].astype(int)] / 59.94
    late -= np.percentile(late, 1)
    print(f"origin {origin}: {len(rows)} frames, decode ms p50 {np.median(rows[:,2]-rows[:,1])*1e3:.0f}")
    for begin in range(0, len(rows), max(1, len(rows) // 16)):
        part = late[begin:begin + max(1, len(rows) // 16)]
        print(f"   frames from {begin:6d}: late by {part.min():6.2f} to {part.max():6.2f} s")

# With the directory of the report of the same trace: the latency per window from when its last frame was due in the live video until its
# result, that is the latency of the chain plus how late the frame arrived. The chains of one window start at the same frame.
if len(sys.argv) > 2:
    import bisect, json
    report = json.load(open(sys.argv[2] + "/analysis.json"))
    report = report.get("data", report)
    windows = {}
    for chain in report["chains"]:
        windows[chain[1]] = max(windows.get(chain[1], 0.0), sum(segment[2] for segment in chain[5]) / 1e6)
    arrivals = sorted((first, sequence, origin) for origin, rows in frames.items() for sequence, first, _ in rows)
    times = [first for first, _, _ in arrivals]
    starts = np.array(sorted(windows)) / 1e3

    def frame_at(time):
        near = bisect.bisect_left(times, time - 3e-6)
        return arrivals[near] if near < len(times) and abs(times[near] - time) < 3e-6 else None

    # The report's times count from the start of its first chain, which is the arrival of one of the frames
    base = max(times, key=lambda first: sum(frame_at(first + start) is not None for start in starts[:12]))
    origin_start = {o: np.percentile([first - packet_of[sequence] / 59.94 for sequence, first, _ in rows], 1) for o, rows in frames.items()}
    chain, late, total, position, matched, origins = [], [], [], [], [], []
    for start in sorted(windows):
        found = frame_at(base + start / 1e3)
        if found is None:
            continue
        first, sequence, origin = found
        chain.append(windows[start]); late.append(first - packet_of[sequence] / 59.94 - origin_start[origin])
        total.append(chain[-1] + late[-1]); position.append(sequence); matched.append(start); origins.append(origin)
    if len(sys.argv) > 4:
        json.dump({str(start): [int(q), float(l), int(o)] for start, q, l, o in zip(matched, position, late, origins)}, open(sys.argv[4], "w"))  # WINDOWS
    show = lambda name, values: print(f"{name:28} p50 {np.median(values):5.1f}  p90 {np.percentile(values, 90):5.1f}  max {np.max(values):5.1f} s")
    print(f"{len(total)} of {len(windows)} windows")
    show("from arrival to result", chain); show("frame late on arrival", late); show("from when due to result", total)
    calm = [t for t, l in zip(total, late) if l < 0.5]
    print(f"{len(calm)} windows whose last frame was not late"); show("from when due to result", calm)

    # Mean parts per window, for the chart: the tracking of the window (assign_window) is the stage named in the third argument
    if len(sys.argv) > 3:
        tracking = [index for index, stage in enumerate(report["stages"]) if stage.startswith(sys.argv[3])]
        longest = {}
        for c in report["chains"]:
            if sum(x[2] for x in c[5]) / 1e6 >= windows[c[1]]:
                longest[c[1]] = sum(x[2] for x in c[5] if x[0] in tracking) / 1e6
        track = np.mean([longest[start] for start in longest])
        print("PARTS", json.dumps({"late": float(np.mean(late)), "rest": float(np.mean(chain) - track), "tracking": float(track), "total": float(np.mean(total)),
                                   "p50": float(np.median(total)), "p90": float(np.percentile(total, 90))}))
