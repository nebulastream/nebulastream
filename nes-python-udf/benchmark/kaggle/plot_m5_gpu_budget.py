# /// script
# dependencies = ["matplotlib"]
# ///
# GPU time per frame in the captures of nsys_capture.sh: the models' times alone on a GPU (m5_isolated.py, 3 streams; det2 linear in its
# megapixels) with the det2 sizes of the capture, against the measured time (3 GPUs / frame rate). The exported reports are in DIR.
# Usage: uv run plot_m5_gpu_budget.py DIR OUT.png TIME [TIME ...]
import collections, os, sqlite3, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
DET1, MAPPERS = 3.94, 3 * 4.8
DET2 = ((0.4, 3.91), (0.8, 5.75), (1.6, 8.73))  # ms = a + b * megapixels for S, M, L, from 2.2, 4.6 and 8.5 megapixels
directory, out, times = sys.argv[1], sys.argv[2], sys.argv[3:]
rows = []
for t in times:
    cuda, gpu = (sqlite3.connect(os.path.join(directory, f"{k}_{t}.sqlite")) for k in ("cuda", "gpu"))
    shift = [c.execute("select utcEpochNs from TARGET_INFO_SESSION_START_TIME").fetchone()[0] for c in (cuda, gpu)]
    begin, end = (x + shift[1] - shift[0] for x in gpu.execute("select min(timestamp), max(timestamp) from GPU_METRICS").fetchone())
    streams = collections.defaultdict(list)  # copies to the host, also those into pinned memory of another GPU's context (copyKind 10)
    for d, s, b in cuda.execute("select deviceId, streamId, bytes from CUPTI_ACTIVITY_KIND_MEMCPY where srcKind=2 and dstKind=1 and start between ? and ?", (begin, end)):
        streams[d, s].append(b)
    frames = calls = pixels = 0
    for b in streams.values():
        if max(b) < 100_000: continue  # mapper
        if set(b) <= {3604480, 901120}: frames += len(b) / 2
        else: calls += len(b) / 2; pixels += sum(b) / 5  # 16 and 4 bytes per 2x2 pixels
    megapixels = pixels / calls / 1e6; fps = frames / (end - begin) * 1e9
    rows.append((megapixels, fps, sum(a + b * megapixels for a, b in DET2)))
    print(f"{t} s: {fps:.1f} frames/s, det2 {megapixels:.2f} megapixels, alone {DET1:.1f} + {MAPPERS:.1f} + {rows[-1][2]:.1f} = {DET1 + MAPPERS + rows[-1][2]:.1f} ms, measured {3000 / fps:.1f} ms")
fig, ax = plt.subplots(figsize=(8.4, 4), dpi=150); y = list(range(len(rows)))[::-1]
left = [0] * len(rows)
for values, color, label in (([DET1] * len(rows), "#eda100", "Detector 1"), ([MAPPERS] * len(rows), "#e34948", "3 mappers"), ([r[2] for r in rows], "#2a78d6", "3 stage-2 detectors")):
    ax.barh(y, values, left=left, height=0.5, color=color, label=label, edgecolor="white", linewidth=1.5); left = [a + b for a, b in zip(left, values)]
for k, (_, fps, _) in zip(y, rows): ax.plot([3000 / fps], [k], marker="D", color="#222222", markersize=7, linestyle="none", label="Measured in the pipeline" if k == y[0] else None)
ax.axvline(50, color="#777777", linewidth=1, linestyle="--"); ax.text(50.5, len(rows) - 0.55, "60 frames/s", color="#555555", fontsize=9, va="bottom")
ax.set_yticks(y, [f"Stage-2 input\n{r[0]:.1f} megapixels" for r in rows]); ax.set_ylim(-0.5, len(rows) - 0.3); ax.set_xlim(0, 85)
ax.set_xlabel("GPU time per frame (ms); three GPUs give 3 ms per ms"); ax.set_title("The models' own GPU time explains the frame rate", loc="left", fontsize=11)
for side in ("top", "right", "left"): ax.spines[side].set_visible(False)
ax.grid(axis="x", color="#dddddd", linewidth=0.6); ax.set_axisbelow(True); ax.legend(frameon=False, fontsize=9, ncols=4, loc="upper center", bbox_to_anchor=(0.45, -0.17))
fig.tight_layout(); fig.savefig(out)
