# /// script
# dependencies = ["matplotlib"]
# ///
# Milestone M5: frames per second over the run (25 s windows, frames that the last mapper finished) for the GPU backends, S+M+L on
# 24 videos (stitched_24). Reads the NES_INFERENCE_TRACE_DIR records of the runs; writes results/m5_backend_rate.png.
import csv, glob, os
import matplotlib.pyplot as plt
runs = [("m5_e2e24_asyncbp3_v2s+v2m+v2l", "ONNX Runtime, asynchronous", "#9aa3ad"),
        ("m5_e2e24_trt3lockb_v2s+v2m+v2l", "TensorRT direct", "#2a6fdb"),
        ("m5_e2e24_trtgraph_lock0_v2s+v2m+v2l", "TensorRT direct with CUDA graphs", "#2e9e6b")]
window = 25.0
here = os.path.dirname(os.path.abspath(__file__))
fig, ax = plt.subplots(figsize=(7.5, 4.2), dpi=150)
for run, label, color in runs:
    traces = sorted(glob.glob(f"/data-ssd/lukas/kaggle-nfl/m4/{run}/trace/*.csv"))
    ends = {path: [(float(r["end"]), int(r["rows"])) for r in csv.DictReader(open(path)) if r["kind"] == "infer"] for path in traces}
    start = min(e for v in ends.values() for e, _ in v)
    last = [v for p, v in ends.items() if "mapper" in os.path.basename(p)]
    stop = max(e for v in last for e, _ in v)
    xs, ys = [], []
    t = start
    while t + window <= stop:
        xs.append(t - start + window / 2)
        ys.append(min(sum(n for e, n in v if t <= e < t + window) for v in last) / window)
        t += window
    ax.plot(xs, ys, marker="o", markersize=4, linewidth=2, color=color, label=f"{label} ({(stop - start):.0f} s)")
ax.axhline(59.94, color="#c0392b", linewidth=1, linestyle="--")
ax.annotate("video rate 59.94", (5, 61), fontsize=8, color="#c0392b")
ax.set_xlabel("time since the first inference (s)")
ax.set_ylabel("frames per second (25 s windows)")
ax.set_title("S+M+L ensemble on 24 videos, 3 A100s: GPU backends", fontsize=10)
ax.set_ylim(0, 75)
ax.grid(axis="y", color="#ddd", linewidth=0.8); ax.spines[["top", "right"]].set_visible(False)
ax.legend(frameon=False, fontsize=8, loc="lower right")
fig.tight_layout(); fig.savefig(os.path.join(here, "results/m5_backend_rate.png"))
