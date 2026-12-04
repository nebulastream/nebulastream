# /// script
# dependencies = ["matplotlib", "numpy"]
# ///
# E167: latency in the second pass of the live video for each window C:W of run_live.sh, against 120:30 (E166_inline*). A window closes when its last frame
# has come, so a kept frame waits up to C frames for it; "frame" adds that wait to the latency of its window. Draws windows.png. Usage: compare.py C:W ...
# MODE@S:W:N:H (inline, oop, ft, each with an optional _rN for round N) are the runs of E170, INLINE of E168 without MODE.
# S:W:N:H are the runs of E168: slices of S frames with W warm-up frames, combined over N frames, with H slices after the one that gives rows.
import csv, json, re, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
TRACES, M5 = "/data-ssd/lukas/kaggle-nfl/traces", "/data-ssd/lukas/kaggle-nfl/m5/results"; FPS = 59.94


def cpus(run):
    rows = list(csv.DictReader(open(f"{M5}/samples_{run}.csv"))); end = float(rows[-1]["seconds"])
    a, b = (min(rows, key=lambda x: abs(float(x["seconds"]) - end + before)) for before in (190, 30))
    used = lambda x: float(x["worker_cpu_s"]) + float(x["children_cpu_s"])
    return (used(b) - used(a)) / (float(b["seconds"]) - float(a["seconds"]))


rows = []
for window in sys.argv[1:]:
    mode, window = window.split("@") if "@" in window else ("", window)
    chunk, warm, combined, ahead = [int(x) for x in window.split(":")] + ([0, 0] if window.count(":") == 1 else [])
    run = "E166_inline" if window == "120:30" else f"E16{8 if combined else 7}_{window.replace(':', '_')}"
    if mode: run = f"E170_{mode}_{window.replace(':', '_')}"
    track_stage = {"oop": r"UDF process .*P(98|109)\b|exec P(107|97|108)\b", "ft": r"UDF calls P2[78]\b|UDF interpreter wait P2[78]\b|exec P2[78]\b"}.get(mode.split("_")[0], r"exec P27\b|exec P28\b" if combined else r"exec P27\b")
    late = json.load(open("../E166/windows_inline.json" if window == "120:30" else f"../{run[:4]}/windows_{run[5:]}.json"))
    data = json.load(open(f"{TRACES}/{run}/report/analysis.json"))["data"]; stages, windows = data["stages"], {}
    for chain in data["chains"]:
        key = int(chain[4].split("/")[1])
        if key not in windows or sum(s[2] for s in chain[5]) > sum(s[2] for s in windows[key][5]): windows[key] = chain
    parts, before = [], {}
    for key, chain in sorted(windows.items()):
        # With slices, a slow slice holds back the windows after it. They come together, and their chains start at the last frame of the slow slice. The last
        # frames of these windows come later, by one slice each.
        held = before.get(chain[1], 0); before[chain[1]] = held + 1
        if str(chain[1]) not in late or late[str(chain[1])][0] < 11102 + max(chunk, combined) + warm: continue
        track = sum(s[2] for s in chain[5] if re.search(track_stage, stages[s[0]])) / 1e6
        parts.append((max(late[str(chain[1])][1], 0), sum(s[2] for s in chain[5]) / 1e6 - track, track - (held * chunk / FPS if combined else 0)))
    p = np.array(parts); total = p.sum(axis=1)
    frame = (total[:, None] + (np.arange(chunk)[None, :] + ahead * chunk) / FPS).ravel()
    score, unweighted = [l.split() for l in open(f"{M5}/runs.txt") if l.split()[0] == run][-1][2:4]
    print(f"{mode:>9} {window:>11} {len(p):4} windows | window s: mean {total.mean():5.2f} p50 {np.median(total):5.2f} p99 {np.percentile(total, 99):5.2f} max {total.max():5.2f} | tracking {p[:, 2].mean():5.2f}"
          f", other {p[:, 1].mean():5.3f}, late {p[:, 0].mean():5.3f} | frame s: mean {frame.mean():5.2f} p99 {np.percentile(frame, 99):5.2f} | CPUs {cpus(run):4.1f} | score {score} unweighted {unweighted}")
    label = f"{chunk} + {warm} frames" + (f", combined over {combined}" + (f", {ahead} slice later" if ahead else "") if combined else "")
    rows.append((window, {"inline": "Inline: ", "oop": "Separate processes: ", "ft": "In process, free-threaded: "}.get(mode.split("_")[0], "") + label, warm, p, ((chunk - 1) / 2 + ahead * chunk) / FPS, cpus(run), score))
fig, ax = plt.subplots(figsize=(8.5, .6 * len(rows) + 1.6), dpi=170)
colors = ["#9aa5b1", "#3b7dd8", "#d9774f"]
for y, (window, chunk, warm, p, wait, used, score) in enumerate(rows):
    left = 0
    for value, color in zip((wait, (p[:, 0] + p[:, 1]).mean(), p[:, 2].mean()), colors):
        ax.barh(y, value, left=left, color=color, height=.55); left += value
    ax.text(left + .1, y, f"{left:.1f} s   ({used:.1f} CPUs, score {float(score):.3f})", va="center", fontsize=9.5)
ax.set_yticks(range(len(rows)), [r[1] for r in rows]); ax.invert_yaxis(); ax.set_xlim(0, max(r[4] + r[3].sum(axis=1).mean() for r in rows) * 1.45)
ax.set_xlabel("Mean latency per frame in the steady state, in seconds"); ax.set_title("Live video: latency by the window of the tracking UDF (inline)", loc="left", fontsize=10.5)
ax.legend([plt.Rectangle((0, 0), 1, 1, color=c) for c in colors], ["Wait for the end of the window", "Decoding, models, other steps", "Tracking UDF"], loc="upper center", bbox_to_anchor=(.4, -.6 / len(rows) - .12), ncol=3, frameon=False, fontsize=9)
for s in ("top", "right", "left"): ax.spines[s].set_visible(False)
ax.tick_params(axis="y", length=0); fig.savefig("windows.png", bbox_inches="tight")
