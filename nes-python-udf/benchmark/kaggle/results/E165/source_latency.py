# /// script
# dependencies = ["av", "numpy"]
# ///
# E165: what the latency of the video source consists of. The server sends packets in decoding order, each frame's packet when its place in that order
# is due. Compares each frame's arrival with the due time of its own packet, and the time in the decoder with the packets that must arrive first.
# Usage: source_latency.py VIDEO TRACE.bin...
import struct, sys
import av, numpy as np
video = av.open(sys.argv[1]); stream = video.streams.video[0]; context = stream.codec_context
packets = [(p.pts, p.dts, p.size) for p in video.demux(stream) if p.dts is not None]
order = sorted(range(len(packets)), key=lambda i: packets[i][0])  # display index -> index of the packet
print(f"{len(packets)} packets, {float(stream.average_rate):.2f} frames/s, codec {context.name}, B-frames held back by the decoder (has_b_frames): {context.has_b_frames}")
shift = np.array([order[k] - k for k in range(len(order))]); print("packet position minus display position, in frames:", dict(zip(*map(lambda a: a.tolist(), np.unique(shift, return_counts=True)))))
for threads in (1, 2, 4, 8, 0):
    v = av.open(sys.argv[1]); s = v.streams.video[0]; s.codec_context.thread_count = threads; s.thread_type = "AUTO"; fed, held = 0, []; got = 0
    for p in v.demux(s):
        if p.dts is None or fed > 600: break
        fed += 1
        for f in p.decode(): held.append(fed - 1 - order[got]); got += 1
    print(f"decoder threads {threads}: a frame comes out {np.mean(held[60:]):.2f} packets after its own (mean), at 59.94/s that is {np.mean(held[60:]) / 59.94 * 1e3:.0f} ms; max {max(held[60:])}")
for path in sys.argv[2:]:
    data = memoryview(open(path, "rb").read()); at = 96; (count,) = struct.unpack_from("<H", data, at); at += 2; types = {}
    for _ in range(count):
        ident, length = struct.unpack_from("<HH", data, at); at += 4; name = bytes(data[at:at + length]).decode(); at += length
        _, size, fields = struct.unpack_from("<BIH", data, at); at += 7; o = {}
        for _ in range(fields):
            (length,) = struct.unpack_from("<H", data, at); at += 2; f = bytes(data[at:at + length]).decode(); at += length; o[f] = struct.unpack_from("<BI", data, at)[1]; at += 5
        types[ident] = (name, size, o)
    rows = {}
    while at < len(data):
        _, length = struct.unpack_from("<HI", data, at); at += 6; end = at + length
        while at < end:
            ident, kind, time = struct.unpack_from("<HBQ", data, at); at += 11; name, size, o = types[ident]
            if name == "source fill" and kind == 1:
                origin, seq, _ = struct.unpack_from("<QQQ", data, at + o["key"]); (first,) = struct.unpack_from("<Q", data, at + o["firstData"])
                if first: rows.setdefault(origin, []).append((seq, first / 1e9, time / 1e9))
            at += size
    r = np.array(sorted(rows[2])); frame = r[:, 0].astype(int) - 1; due = np.array([order[k] for k in frame]) / 59.94
    late = r[:, 1] - due; calm = (frame > 8000) & (frame < 11000); late -= np.percentile(late[calm], 5); old = r[:, 1] - r[:, 0] / 59.94; old -= np.percentile(old, 1)
    q = lambda a: " ".join(f"{np.percentile(a, p) * 1e3:.1f}" for p in (5, 50, 95))
    print(path.split("/")[-2], "calm frames, ms at 5/50/95%: late against the own packet:", q(late[calm]), "| as computed before:", q(old[calm]), "| arrival to emit:", q((r[:, 2] - r[:, 1])[calm]))
