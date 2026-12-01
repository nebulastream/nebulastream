# /// script
# requires-python = ">=3.12"
# dependencies = ["matplotlib", "numpy", "pandas", "scipy", "onnxruntime", "opencv-python-headless"]
# ///
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#    https://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Milestone M5: one figure of K_mat's 4-detector ensemble as one NES query (gen_m4_test.py with
M5_MODELS=v2s,v2m,v2l,v2xl), in the style of plot_pipeline.py (M4). The figure shows the sources, SQL operators, Python
UDFs (compiled by Codon), the models and the sink as a data-flow diagram, with what one frame looks like after the
stages: per detector its helmets7 boxes and its mapper positions. The models run with onnxruntime on the CPU only
(CPUExecutionProvider, FP32); the UDFs of udfs/ run in CPython. The tracking positions of the frame are computed with
pandas as the query computes them. The final labels come from a submission that NES wrote with the 4 detectors; they are
compared with the ground truth (train_labels.csv, IoU > 0.35).
Writes OUT_PREFIX.png and OUT_PREFIX.pdf. PIPELINE_CACHE=FILE.pkl keeps the computed stages for the next run.

Usage: uv run plot_pipeline_m5.py KAGGLE_DIR SUBMISSION.csv OUT_PREFIX [GAME_PLAY VIEW FRAME]
  e.g. taskset -c 0-63 uv run plot_pipeline_m5.py /data-ssd/lukas/kaggle-nfl \\
         /data-ssd/lukas/kaggle-nfl/m4/m5_v2s+v2m+v2l+v2xl/nes_stitched_all.csv results/m5_pipeline \\
         57594_000923 Sideline 250"""

import os
import pickle
import sys

import cv2
import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, Rectangle

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "udfs"))
import kaggle_detection as kd  # noqa: E402
import kaggle_m4 as km  # noqa: E402
import kaggle_tracking as kt  # noqa: E402
import kaggle_udfs as ku  # noqa: E402

kaggle, submission_path, out_prefix = sys.argv[1:4]
game_play, view, frame_no = (sys.argv[4], sys.argv[5], int(sys.argv[6])) if len(sys.argv) > 6 else ("57594_000923", "Sideline", 250)
DETECTORS = ["v2s", "v2m", "v2l", "v2xl"]
# Scores of the NES runs over all 120 training videos (weighted as the competition, unweighted, run time).
SCORES = [("v2s + v2m + v2l + v2xl", "0.948", "0.937", "2269 s"),
          ("v2s + v2m + v2l", "0.947", "0.938", "1342 s"),
          ("v2s + v2m", "0.944", "0.939", "825 s"),
          ("v2s", "0.940", "0.940", "492 s")]


# ----------------------------------------------------------------------------------------- one frame through the stages
def decode(path, number):
    """Frame `number` (1-based, as fno = frame + 1 of the query) as the Video source gives it: uint8 RGB 720×1280."""
    cap = cv2.VideoCapture(path)
    cap.set(cv2.CAP_PROP_POS_FRAMES, number - 1)
    ok, img = cap.read()
    assert ok, f"no frame {number}"
    return cv2.cvtColor(img, cv2.COLOR_BGR2RGB)


def session(path):
    import onnxruntime as ort
    options = ort.SessionOptions()
    options.intra_op_num_threads = 16
    options.inter_op_num_threads = 1
    return ort.InferenceSession(path, options, providers=["CPUExecutionProvider"])


def compute():
    out = {}
    frame = decode(f"{kaggle}/competition/train/{game_play}_{view}.mp4", frame_no)
    batch = frame[np.newaxis]
    models = f"{kaggle}/m2/onnx-m4-trt-resize"
    boxes1, scores1 = session(f"{models}/det1.onnx").run(["boxes", "scores"], {"frame": batch})
    hw_bytes = kd.stage2_hw(boxes1.tobytes(), scores1.tobytes())
    size_bytes = kd.map_size(boxes1.tobytes(), scores1.tobytes())
    hw = np.frombuffer(hw_bytes, dtype=np.int32)
    helmet_size = np.frombuffer(size_bytes, dtype=np.float32)
    det1_box, det1_score = kd.soft_nms(boxes1.reshape(-1, 4), scores1.reshape(-1), 0.10, 30)
    out["det1_box"] = kd._scale_clip(det1_box, 720.0 / 704.0, 1.0)
    out["det1_score"] = det1_score
    out["mean_size"], _ = kd._stage1_sizes(boxes1.tobytes(), scores1.tobytes())
    mapper = session(f"{models}/mapper.onnx")
    out["detectors"] = {}
    for name in DETECTORS:
        print("det2", name, flush=True)
        centers, offsets = session(f"{kaggle}/m5/onnx-det2-{name}/det2.onnx").run(["centers", "offsets"],
                                                                                 {"frame": batch, "hw": hw})
        helmets = np.frombuffer(km.helmets7(offsets.tobytes(), centers.tobytes(), hw_bytes),
                                dtype=np.float32).reshape(-1, 7)
        boxes = np.frombuffer(km.mapper_boxes7(helmets.tobytes()), dtype=np.float32).reshape(1, -1, 4)
        location, simmat, teamvec = mapper.run(["location", "simmat", "teamvec"],
                                               {"frame": batch, "boxes": boxes, "helmet_size": helmet_size.reshape(1, 1)})
        out["detectors"][name] = dict(helmets=helmets, location=location[0],
                                      team=kt.similarity_matrix_to_team(simmat[0].astype(np.float32)))
    out.update(frame=frame, hw=hw.copy(), helmet_size=float(helmet_size[0]))
    return out


cache = os.environ.get("PIPELINE_CACHE")
if cache and os.path.exists(cache):
    stages = pickle.load(open(cache, "rb"))
else:
    stages = compute()
    if cache:
        pickle.dump(stages, open(cache, "wb"))
frame = stages["frame"]
hw = stages["hw"]
dets = stages["detectors"]

# The tracking of the frame as the query builds it: per player the last row with est_frame <= frame (ASOF JOIN), raw x, y.
game_key, play_id = (int(part) for part in game_play.split("_"))
tracking = pd.read_csv(f"{kaggle}/prepared/tracking/{game_key * 1000000 + play_id}.csv",
                       names=["play", "player", "time", "x", "y", "event"])
tracking["t_ms"] = [ku.iso_ms(t) for t in tracking["time"]]
snap_ms = tracking.loc[tracking["event"] == "ball_snap", "t_ms"].min()
tracking["est_frame"] = [ku.est_frame(t, snap_ms) for t in tracking["t_ms"]]
tracking = tracking[~tracking["player"].isin(["H00", "V00"])]
at_frame = tracking[tracking["est_frame"] <= frame_no].sort_values("est_frame").groupby("player").tail(1)

video_frame = f"{game_play}_{view}_{frame_no}"
labels = pd.read_csv(submission_path)
labels = labels[labels["video_frame"] == video_frame]
truth = pd.read_csv(f"{kaggle}/competition/train_labels.csv")
truth = truth[truth["video_frame"] == video_frame]


def matches_truth(row):
    """Right if the ground truth has the same player in a box with IoU > 0.35 (the competition's rule)."""
    t = truth[truth["label"] == row["label"]]
    if len(t) == 0:
        return False
    t = t.iloc[0]
    ix = max(0, min(row["left"] + row["width"], t["left"] + t["width"]) - max(row["left"], t["left"]))
    iy = max(0, min(row["top"] + row["height"], t["top"] + t["height"]) - max(row["top"], t["top"]))
    inter = ix * iy
    return inter / (row["width"] * row["height"] + t["width"] * t["height"] - inter) > 0.35


correct = [matches_truth(row) for _, row in labels.iterrows()]
print(f"frame {frame_no}: hw {hw.tolist()}, mean helmet {stages['mean_size']:.1f} px, det1 {len(stages['det1_box'])} boxes, "
      + ", ".join(f"{n} {len(d['helmets'])}" for n, d in dets.items())
      + f", tracking {len(at_frame)} players, labels {len(labels)} ({sum(correct)} right)")

# The detail region of the frame (all helmets of all detectors and labels, padded, 16:9).
all_h = np.concatenate([d["helmets"] for d in dets.values()])
lefts = np.concatenate([all_h[:, 1], labels["left"]])
rights = np.concatenate([all_h[:, 6], labels["left"] + labels["width"]])
tops = np.concatenate([all_h[:, 0], labels["top"]])
bottoms = np.concatenate([all_h[:, 5], labels["top"] + labels["height"]])
cx, cy = (lefts.min() + rights.max()) / 2, (tops.min() + bottoms.max()) / 2
cw = max(rights.max() - lefts.min() + 60, (bottoms.max() - tops.min() + 40) * 16 / 9)
ch = cw * 9 / 16
crop = [min(max(cx - cw / 2, 0), 1280 - cw), min(max(cy - ch / 2, 0), 720 - ch)]
crop += [crop[0] + cw, crop[1] + ch]  # x0, y0, x1, y1

# ------------------------------------------------------------------------------------------------------------ the figure
W, H = 240, 178  # drawing units; 1 unit = 1/12 inch
COLORS = {  # fill, edge
    "source": ("#dce8f4", "#41698f"),
    "sql": ("#ececec", "#6e6e6e"),
    "udf": ("#fbe4c9", "#b5702a"),
    "model": ("#e5ddf3", "#674f96"),
    "agg": ("#dbeedd", "#3d7d48"),
    "sink": ("#f2dada", "#9a4545"),
}
HOME, AWAY = "#c0392b", "#2e6db3"
plt.rcParams.update({"font.family": "DejaVu Sans"})
fig = plt.figure(figsize=(W / 12, H / 12))
ax = fig.add_axes((0, 0, 1, 1))
ax.set_xlim(0, W)
ax.set_ylim(0, H)
ax.axis("off")
fig.patch.set_facecolor("white")


def node(x, y, w, h, kind, title, lines=(), tag=None, aggregate=False, scale=1.0):
    """A box centred at (x, y): the operator kind (small), the name (bold) and what it does."""
    fill, edge = COLORS[kind]
    ax.add_patch(FancyBboxPatch((x - w / 2, y - h / 2), w, h, boxstyle="round,pad=0,rounding_size=1.2", fc=fill,
                                ec=COLORS["agg"][1] if aggregate else edge, lw=3.2 if aggregate else 1.6, zorder=3))
    rows = ([(tag, dict(fontsize=9.5 * scale, color=edge, style="italic"))] if tag else []) + \
           [(part, dict(fontsize=13 * scale, weight="bold", color="#1e1e1e")) for part in title.split("\n")] + \
           [(line, dict(fontsize=10.5 * scale, color="#333333")) for line in lines]
    step = 2.15 * scale
    top = y + (len(rows) - 1) * step / 2
    for i, (text, style) in enumerate(rows):
        ax.text(x, top - i * step, text, ha="center", va="center", zorder=4, **style)
    return dict(l=x - w / 2, r=x + w / 2, t=y + h / 2, b=y - h / 2, x=x, y=y)


def arrow(points, color="#444444", dashed=False):
    """A line through points with an arrow head at the end."""
    xs, ys = zip(*points)
    ax.plot(xs[:-1] + (xs[-1],), ys, color=color, lw=1.8, ls="--" if dashed else "-", zorder=2,
            solid_capstyle="butt")
    ax.annotate("", xy=points[-1], xytext=points[-2], zorder=2,
                arrowprops=dict(arrowstyle="-|>,head_length=0.9,head_width=0.45", color=color, lw=1.8,
                                shrinkA=0, shrinkB=0))


def image_axes(x0, y0, w, h):
    a = fig.add_axes((x0 / W, y0 / H, w / W, h / H))
    a.set_xticks([])
    a.set_yticks([])
    for spine in a.spines.values():
        spine.set_color("#888888")
    return a


def caption(x, y, text, ha="center", fontsize=10):
    ax.text(x, y, text, ha=ha, va="top", fontsize=fontsize, color="#333333", linespacing=1.25)


def show_crop(a, image):
    a.imshow(image)
    a.set_xlim(crop[0], crop[2])
    a.set_ylim(crop[3], crop[1])


def draw_box(a, left, top, width, height, color, lw=1.2):
    a.add_patch(Rectangle((left, top), width, height, fill=False, ec=color, lw=lw))


def band(x0, y0, x1, y1, label):
    ax.add_patch(FancyBboxPatch((x0, y0), x1 - x0, y1 - y0, boxstyle="round,pad=0,rounding_size=2", fc="#f7f7f5",
                                ec="#d4d4d0", lw=1.0, zorder=0))
    ax.text(x0 + 1.5, y1 - 1.2, label, ha="left", va="top", fontsize=11.5, color="#6a6a66", weight="bold", zorder=1)


def topdown(a, det, size=22):
    loc = det["location"]
    team_a = det["team"] > 0.5
    a.scatter(loc[team_a, 0], loc[team_a, 1], s=size, c="#2b2b2b", ec="white", lw=0.5)
    a.scatter(loc[~team_a, 0], loc[~team_a, 1], s=size, c="white", ec="#2b2b2b", lw=0.8)
    a.set_aspect("equal", adjustable="datalim")
    a.margins(0.15)
    a.set_facecolor("#eef3ea")


ax.text(2, H - 2.5, "NFL helmet assignment (K_mat's 4-detector ensemble) as one NebulaStream query",
        ha="left", va="top", fontsize=21, weight="bold", color="#1e1e1e")
ax.text(2, H - 7.2, f"Video {game_play.replace('_', '-')} {view}: one frame (frame {frame_no}) after each stage. "
        "The Python UDFs are compiled by Codon; the models run in MODEL_INFERENCE.",
        ha="left", va="top", fontsize=13, color="#444444")

# Bands: per frame (video), per frame (tracking), per video.
TOP = 167
band(1, 85, 239, TOP, "Per frame: helmet detection and mapping, 4 detectors")
band(1, 1, 181, 83, "Per frame: positions of the players from the tracking file (window: the whole play)")
band(183, 1, 239, 83, "Per segment")

# --- the shared start of the video branch: frames, det1, stage2_hw
ROWS = [154, 136, 118, 100]  # one row per detector
Y1, H1, W1 = ROWS[0], 16, 27
n_frames = node(16, Y1, W1, H1, "source", "frames", ["decoded RGB 720×1280", "fno = frame + 1"], tag="Video source")
n_det1 = node(49, Y1, W1, H1, "model", "det1", ["stage-1 helmet detector", "→ boxes, scores"], tag="Model")
n_s2 = node(82, Y1, W1, H1, "udf", "stage2_hw, map_size", ["soft-NMS, mean helmet size", "→ hw (zoom), helmet_size"],
            tag="Python UDFs")
for a, b in [(n_frames, n_det1), (n_det1, n_s2)]:
    arrow([(a["r"], Y1), (b["l"], Y1)])

IY, IW, IH = 126, 30, 30 * 9 / 16
a = image_axes(16 - IW / 2, IY, IW, IH)
a.imshow(frame)
a.add_patch(Rectangle((crop[0], crop[1]), crop[2] - crop[0], crop[3] - crop[1], fill=False, ec="white", lw=1.3, ls="--"))
caption(16, IY - 0.8, "The frame\n(dashed: detail in the next images)")

a = image_axes(49 - IW / 2, IY, IW, IH)
show_crop(a, frame)
for box, score in zip(stages["det1_box"], stages["det1_score"]):
    draw_box(a, box[1], box[0], box[3] - box[1], box[2] - box[0], "#ffd400" if score > 0.25 else "#bbbbbb",
             1.3 if score > 0.25 else 0.7)
caption(49, IY - 0.8, f"det1: {len(stages['det1_box'])} best boxes after soft-NMS\n(yellow: score > 0.25)")

a = image_axes(82 - IW / 2, IY, IW, IH)
h2, w2 = int(hw[0]), int(hw[1])
a.add_patch(Rectangle((0, 0), w2, h2, fc="#e5ddf3", ec="#674f96", lw=1.2, zorder=0))
a.imshow(frame, extent=(0, 1280, 720, 0), zorder=1)
a.set_xlim(-60, w2 + 60)
a.set_ylim(h2 * 1.0 + 60, -60)
a.set_aspect("equal")
a.text(w2 * 0.62, h2 * 0.62, f"hw = {h2} × {w2}", ha="center", va="center", fontsize=11, weight="bold", color="#3c2c63")
a.text(w2 * 0.62, h2 * 0.83, f"× {w2 / 1280:.1f} of 720 × 1280", ha="center", va="center", fontsize=9.5,
       color="#3c2c63")
for spine in a.spines.values():
    spine.set_visible(False)
caption(82, IY - 0.8, f"Mean helmet {stages['mean_size']:.1f} px: every det2 sees\nthe frame zoomed to ~25-px helmets")

# Notes and the scores, below the images.
NOTE = dict(ha="left", va="top", fontsize=9.5, color="#555555", linespacing=1.3)
ax.text(3, 117.5,
        "• The 4 det2 operators run one after the other in one chain; the figure draws them side by side.\n"
        "• Each det2 does the bicubic resize to hw inside its ONNX graph.\n"
        "• Precision: the detectors run in TensorRT FP16. The mapper runs in FP32 (marker file\n"
        "   mapper.onnx.trt-fp32), because its location head underflows in FP16.\n"
        "• No box fusion per frame: K_mat's code has one, but it is commented out.", **NOTE)
TX, TY = 3, 101.5
ax.text(TX, TY, "Score over all 120 training videos (NES runs)", ha="left", va="top", fontsize=10, weight="bold",
        color="#333333")
cols = [(TX + 1, "left", "detectors"), (TX + 48, "right", "score"), (TX + 66, "right", "unweighted"),
        (TX + 82, "right", "run time")]
for i, row in enumerate([("detectors", "score", "unweighted", "run time")] + SCORES):
    y = TY - 3.4 - i * 2.4
    for (x, ha, _), text in zip(cols, row):
        style = dict(color="#666666", style="italic") if i == 0 else dict(color="#333333")
        if i == 1:
            style["weight"] = "bold"
        if text == "running":
            style.update(color="#999999", style="italic")
        ax.text(x, y, text, ha=ha, va="top", fontsize=9.5, **style)
ax.plot([TX, TX + 83], [TY - 5.6, TY - 5.6], color="#cccccc", lw=0.8)

# --- one row per detector: det2_X → helmets7 → boxes → mapper_i → positions → pack
BUS = 98.5
arrow([(n_s2["r"], Y1), (102, Y1)])
ax.plot([BUS, BUS], [ROWS[0], ROWS[-1]], color="#444444", lw=1.8, zorder=2)
SW, SH = 24, 24 * 9 / 16  # small images
MW = 18
ax.text(146 + SW / 2, TOP - 2.2, "helmets7 boxes on the crop", ha="center", va="top", fontsize=9.5, color="#555555",
        style="italic")
ax.text(194 + MW / 2, TOP - 2.2, "top-down, 2 teams", ha="center", va="top", fontsize=9.5, color="#555555",
        style="italic")
for i, (name, y) in enumerate(zip(DETECTORS, ROWS)):
    det = dets[name]
    if i > 0:
        arrow([(BUS, y), (102, y)])
    n_d2 = node(112, y, 20, 11, "model", f"det2_{name}", ["→ centers, offsets"], tag="Model", scale=0.9)
    n_h = node(134.5, y, 17, 11, "udf", "helmets7", [f"→ h{i} [K×7]"], tag="Python UDF", scale=0.9)
    arrow([(n_d2["r"], y), (n_h["l"], y)])
    arrow([(n_h["r"], y), (146, y)])
    a = image_axes(146, y - SH / 2, SW, SH)
    show_crop(a, frame)
    for h in det["helmets"]:
        draw_box(a, h[1], h[0], h[3], h[2], "#00e5ff", 1.0)
    caption(146 + SW / 2, y - SH / 2 - 0.5, f"{name}: {len(det['helmets'])} helmets", fontsize=9)
    n_m = node(182, y, 18, 11, "model", f"mapper{i}", ["on boxes of h" + str(i)], tag="Model", scale=0.9)
    arrow([(146 + SW, y), (n_m["l"], y)])
    arrow([(n_m["r"], y), (194, y)])
    topdown(image_axes(194, y - SH / 2, MW, SH), det, size=24)
    arrow([(194 + MW, y), (216, y)])
n_pack = node(226.5, (ROWS[0] + ROWS[-1]) / 2, 21, ROWS[0] - ROWS[-1] + 12, "udf", "pack_one,\npack_add",
              ["", "one row per frame,", "4 parts per column:", "helmets, location,", "simmat, teamvec"],
              tag="Python UDFs", scale=0.9)

# --- row 2 and 3: the tracking branch (as in M4)
YA, YB, HN, WN = 70, 34, 11, 23
n_trk = node(14, YA, WN, HN, "source", "tracking", ["player, time, x, y, event"], tag="File source")
n_iso = node(40, YA, WN, HN, "udf", "iso_ms", ["time → epoch ms"], tag="Python UDF")
n_snap = node(66, 55.5, WN + 3, HN + 1, "agg", "ball snap", ["WHERE event = 'ball_snap'", "MIN(t_ms) per play"],
              tag="Aggregation")
n_jp = node(92, YA, WN, HN, "agg", "JOIN on play", ["each row + snap time"], tag="Join")
n_fa = node(119, YA, WN + 5, HN, "udf", "frame_axis, player_key", ["time → video frame"], tag="Python UDFs")
n_pl = node(119, 52, WN + 5, HN + 1, "agg", "players of the play", ["COUNT per player,", "WHERE not H00 / V00"],
            tag="Aggregation")
n_tk = node(14, YB, WN, HN, "source", "ticks", ["frame numbers (gray", "16-px decode)"], tag="Video source")
n_fno = node(40, YB, WN, HN, "sql", "projection", ["fno = frame + 1"], tag="SQL operator")
n_jf = node(92, YB, WN, HN, "agg", "JOIN on play", ["each frame × player"], tag="Join")
n_pk = node(119, YB, WN, HN, "udf", "player_key", ["key = play : player"], tag="Python UDF")
n_asof = node(145, YB, WN - 1, HN, "agg", "ASOF JOIN", ["last row at or", "before the frame"], tag="Join")
n_pt = node(169, YB, WN - 1, HN + 2, "udf", "pack_tracking", ["GROUP BY frame", "→ x, y of all players"],
            tag="Aggregate UDF", aggregate=True)
arrow([(n_trk["r"], YA), (n_iso["l"], YA)])
arrow([(n_iso["r"], YA), (n_jp["l"], YA)])
arrow([(n_iso["x"], n_iso["b"]), (n_iso["x"], 55.5), (n_snap["l"], 55.5)])
arrow([(n_snap["r"], 55.5), (n_jp["x"], 55.5), (n_jp["x"], n_jp["b"])])
arrow([(n_jp["r"], YA), (n_fa["l"], YA)])
arrow([(n_fa["x"], n_fa["b"]), (n_pl["x"], n_pl["t"])])
arrow([(n_pl["l"], 52), (n_jf["x"], 52), (n_jf["x"], n_jf["t"])])
arrow([(n_tk["r"], YB), (n_fno["l"], YB)])
arrow([(n_fno["r"], YB), (n_jf["l"], YB)])
arrow([(n_jf["r"], YB), (n_pk["l"], YB)])
arrow([(n_pk["r"], YB), (n_asof["l"], YB)])
arrow([(n_fa["r"], YA), (n_asof["x"], YA), (n_asof["x"], n_asof["t"])])
arrow([(n_asof["r"], YB), (n_pt["l"], YB)])

# Tracking image: the positions of the frame on a field sketch.
a = image_axes(124, 3.5, 54, 21)
a.set_facecolor("#e6efe0")
xs, ys = at_frame["x"].to_numpy(), at_frame["y"].to_numpy()
xc, yc = (xs.min() + xs.max()) / 2, (ys.min() + ys.max()) / 2
scale = max((xs.max() - xs.min() + 8) / 54, (ys.max() - ys.min() + 6) / 21)  # yards per drawing unit
a.set_xlim(xc - 27 * scale, xc + 27 * scale)
a.set_ylim(yc - 10.5 * scale, yc + 10.5 * scale)
for yard in range(0, 121, 5):
    a.axvline(yard, color="white", lw=2.0 if yard % 10 == 0 else 0.8, zorder=0)
for yl in (0, 53.3):
    a.axhline(yl, color="white", lw=2.0, zorder=0)
for _, row in at_frame.iterrows():
    color = HOME if row["player"].startswith("H") else AWAY
    a.scatter(row["x"], row["y"], s=34, c=color, ec="white", lw=0.6, zorder=3)
    a.text(row["x"], row["y"] + 0.9, row["player"], ha="center", va="bottom", fontsize=7.5, color=color, zorder=4, clip_on=True)
caption(122, 24.5, f"Tracking of frame {frame_no}:\n{len(at_frame)} players on the field\n"
        "(red: home H, blue: visitors V;\nwhite lines every 5 yards)", ha="right")

# --- the per-video part
n_jfno = node(214, 77, 24, 10, "agg", "JOIN ON fno", ["frame + its tracking"], tag="Join")
n_assign = node(211, 59, 54, 20, "udf", "assign_ensemble",
                ["GROUP BY segment, sliding windows of 150 frames,", "advance 120. Runs 4 states (registration +",
                 "tracker per detector) on one random stream.", "At the window end, per frame: each tracker votes,",
                 "wbf_hangarian merges the boxes and votes", "of all 4 trackers, Hungarian assigns the labels"],
                tag="Aggregate UDF", aggregate=True, scale=0.95)
n_expl = node(199, 41.5, 28, 10.5, "udf", "explode_submission", ["one row per helmet, keeps", "the last 120 frames"],
              tag="Table UDF", scale=0.95)
n_sink = node(228, 41.5, 18, 10.5, "sink", "file", ["frame, label, box"], tag="Sink", scale=0.95)
arrow([(233, n_pack["b"]), (233, 77), (n_jfno["r"], 77)])
arrow([(n_pt["r"], YB), (181.5, YB), (181.5, 77), (n_jfno["l"], 77)])
arrow([(n_jfno["x"], n_jfno["b"]), (n_jfno["x"], n_assign["t"])])
arrow([(n_expl["x"], n_assign["b"]), (n_expl["x"], n_expl["t"])])
arrow([(n_expl["r"], 41.5), (n_sink["l"], 41.5)])

RW = 48
a = image_axes(211 - RW / 2, 7.5, RW, RW * 9 / 16)
show_crop(a, frame)
for (_, row), ok in zip(labels.iterrows(), correct):
    color = "#2ecc40" if ok else "#ff4136"
    draw_box(a, row["left"], row["top"], row["width"], row["height"], color, 1.3)
    a.text(row["left"] + row["width"] / 2, row["top"] - 2, row["label"], ha="center", va="bottom", fontsize=7.5,
           color="white", weight="bold", bbox=dict(boxstyle="round,pad=0.12", fc=color, ec="none", alpha=0.85))
arrow([(n_sink["x"], n_sink["b"]), (n_sink["x"], 7.5 + RW * 9 / 16)], dashed=True)
caption(211, 6.9, f"Result rows of frame {frame_no}: {sum(correct)} of {len(labels)} labels right "
        "(green; red: wrong)", fontsize=9.5)

# Legend.
legend = [("source", "Source"), ("sql", "SQL operator"), ("udf", "Python UDF (Codon)"), ("model", "Model (MODEL_INFERENCE)"),
          ("agg", "Aggregation / join"), ("sink", "Sink")]
for i, (kind, text) in enumerate(legend):
    fill, edge = COLORS[kind]
    lx, ly = 4 + (i % 2) * 40, 20 - (i // 2) * 5.5
    ax.add_patch(FancyBboxPatch((lx, ly), 5, 3.2, boxstyle="round,pad=0,rounding_size=0.6", fc=fill, ec=edge, lw=1.4))
    ax.text(lx + 6.2, ly + 1.6, text, ha="left", va="center", fontsize=10.5, color="#333333")
ax.add_patch(FancyBboxPatch((4, 3.3), 5, 3.2, boxstyle="round,pad=0,rounding_size=0.6", fc=COLORS["udf"][0],
                            ec=COLORS["agg"][1], lw=3.0))
ax.text(10.2, 4.9, "Aggregate UDF (a Python UDF over a group or window)", ha="left", va="center",
        fontsize=10.5, color="#333333")

fig.savefig(out_prefix + ".png", dpi=150)
fig.savefig(out_prefix + ".pdf")
print(out_prefix + ".png", out_prefix + ".pdf")
