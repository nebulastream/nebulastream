# /// script
# dependencies = ["numpy"]
# ///
# E165: the one thread that launches all model calls (InferenceLaunchThread): how long it was silent, per 15 s of the run. A silent time of more than 20 ms
# while calls are under way is a stall, e.g. a new execution context for an image size that the slot has not seen. Usage: launch_stalls.py TRACE.bin PLAN
import collections, re, struct, sys
import numpy as np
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


def tag(text):
    h = 0xcbf29ce484222325
    for b in text.encode(): h = ((h ^ b) * 0x100000001b3) % 2**64
    return h


models = {tag(m[2]): int(m[1]) for m in re.finditer(r"pipeline (\d+) - InferenceSink\(channelId: ([\w-]+)\)", open(sys.argv[2]).read())}
points, calls, threads = [], [], collections.Counter()
while at < len(data):
    thread, length = struct.unpack_from("<HI", data, at); at += 6; end = at + length
    while at < end:
        ident, kind, time = struct.unpack_from("<HBQ", data, at); at += 11
        name, size, o = types[ident]
        if name in ("handoff call", "handoff take"):
            get = lambda f: struct.unpack_from("<Q", data, at + o[f])[0]
            if get("channel") in models:
                threads[thread] += 1; points.append(time)
                if name == "handoff call":
                    calls.append((get("submitted"), get("began"), get("ended"), models[get("channel")])); points.append(get("submitted"))
        at += size
t0 = min(points); p = np.sort(np.array(points) - t0) / 1e9; c = (np.array([x[:3] for x in calls], dtype=np.float64) - t0) / 1e9
busy = np.sort(c[:, :1], axis=0)
gap = np.diff(p); order = np.argsort(-gap)
active = lambda t: np.sum((c[:, 0] < t) & (c[:, 2] > t))
print("threads", dict(threads), "| longest silences with calls under way (at s: ms, calls):", "; ".join(f"{p[i]:.1f}: {gap[i]*1e3:.0f}, {active(p[i] + gap[i] / 2)}" for i in order[:14] if active(p[i] + gap[i] / 2)))
print("15 s bin:   stalled s   stalls   GPU busy, sum of the calls / 3 GPUs   submit to GPU start, mean ms")
for b in range(int(p[-1] // 15) + 1):
    s = [i for i in np.where((p[:-1] // 15 == b) & (gap > .02))[0] if active(p[i] + gap[i] / 2)]
    k = c[c[:, 0] // 15 == b]
    print(f"{b * 15:6d}   {sum(gap[i] for i in s):9.1f} {len(s):8d} {np.sum(k[:, 2] - k[:, 1]) / 45:20.2f} {1e3 * np.mean(k[:, 1] - k[:, 0]):30.1f}")
# What the thread did in the stalls: a stall that begins with a submission is inside trySubmit of that model
names = {}
subs = sorted((int(x[0] - t0), x[3]) for x in calls); at_time = {t: m for t, m in subs}; raw = np.sort(np.array(points) - t0)
inside, total, per_model, lengths = 0.0, 0.0, collections.Counter(), collections.defaultdict(list)
for i in np.where(gap > .02)[0]:
    if not active(p[i] + gap[i] / 2): continue
    total += gap[i]; model = at_time.get(int(raw[i]))
    if model is not None: inside += gap[i]; per_model[model] += 1; lengths[model].append(gap[i] * 1e3)
print(f"stalls {total:.1f} s, inside a submission {inside:.1f} s; per model (pipeline: stalls, median ms):", ", ".join(f"P{m}: {n}, {np.median(lengths[m]):.0f}" for m, n in sorted(per_model.items())))
