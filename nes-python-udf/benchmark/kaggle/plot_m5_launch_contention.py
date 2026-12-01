# /// script
# dependencies = ["matplotlib"]
# ///
# Milestone M5: mapper throughput on one GPU against the number of sessions that launch on it (results/m5_launch_contention.txt).
import os
import matplotlib.pyplot as plt
here = os.path.dirname(os.path.abspath(__file__))
rows = [line.split() for line in open(os.path.join(here, "results/m5_launch_contention.txt")) if line.strip() and not line.startswith("#")]
labels = {"plain": "TensorRT, threads launch freely", "device_lock": "one thread at a time launches per GPU", "cuda_graph": "CUDA graph replay"}
colors = {"plain": "#2a6fdb", "device_lock": "#e8853d", "cuda_graph": "#2e9e6b"}
fig, ax = plt.subplots(figsize=(7, 4.2), dpi=150)
for variant in labels:
    points = [(int(r[1]), float(r[4])) for r in rows if r[0] == "mapper_fp32" and r[3] == variant]
    ax.plot(*zip(*points), marker="o", linewidth=2, markersize=6, color=colors[variant], label=labels[variant])
    ax.annotate(f"{points[-1][1]:.0f}", points[-1], textcoords="offset points", xytext=(6, -3), fontsize=9, color="#333")
ax.set_xlabel("sessions on the GPU (one thread each)")
ax.set_ylabel("mapper calls per second")
ax.set_title("Mapper (TensorRT FP32) on one A100: launches of several sessions block each other", fontsize=10)
ax.set_xticks([1, 2, 4, 7]); ax.set_ylim(0, 210)
ax.grid(axis="y", color="#ddd", linewidth=0.8); ax.spines[["top", "right"]].set_visible(False)
ax.legend(frameon=False, fontsize=9, loc="lower right")
fig.tight_layout(); fig.savefig(os.path.join(here, "results/m5_launch_contention.png"))
