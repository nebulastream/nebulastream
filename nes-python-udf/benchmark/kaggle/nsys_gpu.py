# /// script
# dependencies = ["numpy"]
# ///
# What the GPUs do in a capture of nsys_capture.sh (both reports exported with `nsys export --type=sqlite`): per GPU the hardware
# counters, how many model calls run at the same time, and the counters by that number; and per model the calls and their elapsed
# time (with other calls on the GPU; for the cost of a model see m5_isolated.py and plot_m5_gpu_budget.py).
# A stream belongs to one call slot, so to one model. Its model follows from the bytes of its outputs (copies to the host): the
# mapper has small ones, det1 always the same two, det2 large ones of varying size. The det2 sizes are S, M, L by their elapsed time.
# Usage: uv run nsys_gpu.py CUDA.sqlite GPU.sqlite
import collections, sqlite3, sys
import numpy as np
cuda, gpu = (sqlite3.connect(f) for f in sys.argv[1:3])
epoch = [c.execute("select utcEpochNs from TARGET_INFO_SESSION_START_TIME").fetchone()[0] for c in (cuda, gpu)]
DET1_OUTPUTS = {3604480, 901120}  # boxes and scores of a 720x1280 frame
wanted = ["GPC Clock Frequency [MHz]", "GR Active [Throughput %]", "SMs Active [Throughput %]", "SM Issue [Throughput %]", "Tensor Active [Throughput %]",
          "DRAM Read Bandwidth [Throughput %]", "DRAM Write Bandwidth [Throughput %]", "PCIe RX Throughput [Throughput %]", "PCIe TX Throughput [Throughput %]"]
types = sorted({t for (t,) in gpu.execute("select distinct typeId from TARGET_INFO_GPU_METRICS")})
metrics = {}
for index, typ in enumerate(types):
    ids = {n: i for i, n in gpu.execute("select metricId, metricName from TARGET_INFO_GPU_METRICS where typeId=?", (typ,))}
    for n in wanted:
        rows = np.array(gpu.execute("select timestamp, value from GPU_METRICS where typeId=? and metricId=? order by timestamp", (typ, ids[n])).fetchall(), dtype=np.int64)
        metrics[index, n] = (rows[:, 0] + epoch[1], rows[:, 1] / 1e6 if "MHz" in n else rows[:, 1])
calls = np.array([(s + epoch[0], e + epoch[0], d, st) for s, e, d, st in cuda.execute("select start, end, deviceId, streamId from CUPTI_ACTIVITY_KIND_GRAPH_TRACE")], dtype=np.int64)
begin = max(calls[:, 0].min(), metrics[0, wanted[0]][0][0]) + 200_000_000
end = min(calls[:, 1].max(), metrics[0, wanted[0]][0][-1]) - 200_000_000
print(f"window {(end - begin) / 1e9:.1f} s")
# model of each stream
outputs = collections.defaultdict(list)
for d, st, b in cuda.execute("select deviceId, streamId, bytes from CUPTI_ACTIVITY_KIND_MEMCPY where copyKind=2 order by start"):
    outputs[d, st].append(b)
model = {}
for key in {(int(d), int(s)) for d, s in calls[:, 2:]}:
    b = outputs[key]
    kind = "mapper" if max(b) < 100_000 else "det1" if set(b) <= DET1_OUTPUTS else "det2"
    model[key] = kind
for d in sorted({k[0] for k in model}):
    det2 = sorted((np.mean(np.diff(calls[(calls[:, 2] == d) & (calls[:, 3] == k[1])][:, :2], axis=1)), k) for k, m in model.items() if k[0] == d and m == "det2")
    for (_, k), size in zip(det2, ("S", "M", "L")): model[k] = "det2 " + size
inside = calls[(calls[:, 1] > begin) & (calls[:, 0] < end)]
edges = collections.defaultdict(list)
for s, e, d, st in inside:
    edges[int(d)] += [(max(s, begin), 1, (int(d), int(st))), (min(e, end), -1, (int(d), int(st)))]
levels, steps = collections.defaultdict(collections.Counter), {}
for d, events in edges.items():
    events.sort(key=lambda x: (x[0], x[1])); running = collections.Counter(); last = begin; times, counts = [begin], [0]
    for t, delta, key in events:
        k = sum(running.values()); levels[d][k] += t - last
        running[key] += delta; last = t; times.append(t); counts.append(k + delta)
    levels[d][sum(running.values())] += end - last; steps[d] = (np.array(times), np.array(counts))
print(f"\n{'model':8} {'calls/s':>8} {'elapsed ms':>11}   (all GPUs)")
for m in sorted(set(model.values())):
    c = np.array([e - s for s, e, d, st in inside if model[int(d), int(st)] == m])
    print(f"{m:8} {len(c) / (end - begin) * 1e9:8.1f} {c.mean() / 1e6:11.1f}")
print("\nshare of time with k calls running on the GPU")
for d in sorted(levels): print(f"GPU {d}: " + "  ".join(f"{k}: {100 * v / (end - begin):.0f}%" for k, v in sorted(levels[d].items())))
print("\ncounters, mean over the window (and by the number of running calls)")
for n in wanted:
    line = []
    for d in range(len(types)):
        t, v = metrics[d, n]; sel = (t >= begin) & (t < end); line.append(f"{v[sel].mean():7.1f}")
    by = collections.defaultdict(list)
    for d in steps:
        t, v = metrics[d, n]; sel = (t >= begin) & (t < end); k = steps[d][1][np.searchsorted(steps[d][0], t[sel], side="right") - 1]
        for level in range(8): by[level].append(v[sel][k == level])
    print(f"{n[:34]:34} GPUs {' '.join(line)}   by k: " + " ".join(f"{level}:{np.concatenate(by[level]).mean():.0f}" for level in range(8) if sum(map(len, by[level])) > 200))
