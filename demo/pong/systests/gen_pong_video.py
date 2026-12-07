# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Writes a lossless NUT clip of Pong frames and nes-systests/function/image/ImagePong.test with expected values from OpenCV.

Run from the repository root: `uv run --no-project --with numpy --with av --with opencv-python-headless python demo/pong/systests/gen_pong_video.py`.
"""
import random, sys
from pathlib import Path
import av, cv2, numpy as np
REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO / "demo"))
from pong.app import GOLDEN_CASES
from pong.game import Ball, initial_state, read_seven_segment, Renderer
from pong.spe.nes import NesQueries
from pong.streams import Geometry, Params

g = Geometry()
q = NesQueries(Params())
renderer = Renderer(g)
frames = []
for name, c in GOLDEN_CASES:
    s = initial_state(g, random.Random(0))
    s.ball = Ball(*(c["ball"] or (0.0, 0.0)), visible=c["ball"] is not None)
    s.p1.y, s.p2.y = c["p1"], c["p2"]
    s.score1, s.score2 = c["score"]
    frames.append((name, renderer.render(s).copy(), c["score"]))

clip = REPO / "nes-systests/testdata/small/video/pong_640x480_ffv1.nut"
clip.parent.mkdir(parents=True, exist_ok=True)
with av.open(str(clip), "w", format="nut") as out:
    st = out.add_stream("ffv1", rate=30)
    st.width, st.height, st.pix_fmt = g.width, g.height, "bgr0"
    st.time_base = __import__("fractions").Fraction(1, 30)
    for i, (_, img, _) in enumerate(frames):
        f = av.VideoFrame.from_ndarray(img, format="bgr24").reformat(format="bgr0")
        f.pts = i
        for p in st.encode(f):
            out.mux(p)
    for p in st.encode():
        out.mux(p)
print("clip", clip, clip.stat().st_size)

# check lossless
with av.open(str(clip)) as inp:
    dec = [f.to_ndarray(format="bgr24") for f in inp.decode(video=0)]
assert all(np.array_equal(a, b[1]) for a, b in zip(dec, frames)), "not lossless"

def blob(img, p):
    x0, y0, x1, y1 = p["crop"]
    crop = img[y0:y1, x0:x1]
    m = cv2.inRange(cv2.cvtColor(crop, cv2.COLOR_BGR2HSV), np.array(p["low"]), np.array(p["high"]))
    m = cv2.morphologyEx(m, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (p["kernel"],) * 2))
    n, _, stats, cents = cv2.connectedComponentsWithStats(m, connectivity=8)
    best = None
    for i in range(1, n):
        a = stats[i, cv2.CC_STAT_AREA]
        if p["area"][0] <= a <= p["area"][1] and (best is None or a > best[2]):
            best = (cents[i][0] + x0, cents[i][1] + y0, a)
    if best is None:
        return (0, 0.5, 0.5)  # not found: BITS gives 0, plus the 0.5 pixel-center offset
    return (1, round(best[0] * 4) / 4 + 0.5, round(best[1] * 4) / 4 + 0.5)

params = q.blob_params()
thr = q.score_threshold()
lines = []
for i, (name, img, score) in enumerate(frames):
    b, p1, p2 = blob(img, params["ball"]), blob(img, params["p1"]), blob(img, params["p2"])
    s1 = read_seven_segment(img, g.score_rect(1), 2, thr)
    s2 = read_seven_segment(img, g.score_rect(2), 2, thr)
    assert (s1, s2) == score
    lines.append(f"{i} {b[0]} {b[1]} {b[2]} {p1[0]} {p1[2]} {p2[0]} {p2[2]} {s1} {s2}")

def fmt_blob(obj):
    return q._blob(obj, params[obj]).replace("img,", "img,")

x0, y0, x1, y1 = g.score_rect(1)
X0, Y0, X1, Y1 = g.score_rect(2)
test = f"""# name: function/image/ImagePong.test
# description: The Pong demo's ingest chain (queries Q1a and Q1b in one query) on a lossless clip of frames that pong.py
# renders: the Video source, IMAGE_FROM_RAW, the IMAGE_* blob chain per object, IMAGE_READ_7SEG on the score band and
# BITS to unpack. Expected values come from OpenCV in Python. Frames: {', '.join(n for n, _, _ in frames)}.
# groups: [Function, FunctionImage, Video]

CREATE LOGICAL SOURCE pong_video(pts INT64 NOT NULL, width UINT32 NOT NULL, height UINT32 NOT NULL, image VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR pong_video TYPE Video SET(
       'NATIVE' AS INPUT_FORMATTER."TYPE",
       'TESTDATA/small/video/pong_640x480_ffv1.nut' AS VIDEO_SOURCE.URL,
       'nut' AS VIDEO_SOURCE."FORMAT",
       '1/30' AS VIDEO_SOURCE.PTS_TIME_BASE,
       'bgr24' AS VIDEO_SOURCE.PIXEL_FORMAT
);

CREATE SINK features(frame INT64 NOT NULL, ball_found UINT64 NOT NULL, ball_x FLOAT64 NOT NULL, ball_y FLOAT64 NOT NULL, p1_found UINT64 NOT NULL, p1_y FLOAT64 NOT NULL, p2_found UINT64 NOT NULL, p2_y FLOAT64 NOT NULL, s1 INT64 NOT NULL, s2 INT64 NOT NULL) TYPE File;

SELECT frame,
       BITS(ball, 0, 1) AS ball_found, BITS(ball, 1, 16) / 4.0 + 0.5 AS ball_x, BITS(ball, 17, 16) / 4.0 + 0.5 AS ball_y,
       BITS(p1, 0, 1) AS p1_found, BITS(p1, 17, 16) / 4.0 + 0.5 AS p1_y,
       BITS(p2, 0, 1) AS p2_found, BITS(p2, 17, 16) / 4.0 + 0.5 AS p2_y,
       s1, s2
FROM (SELECT frame,
             {fmt_blob('ball')},
             {fmt_blob('p1')},
             {fmt_blob('p2')},
             IMAGE_READ_7SEG(img, {x0}, {y0}, {x1}, {y1}, 2, {thr}) AS s1,
             IMAGE_READ_7SEG(img, {X0}, {Y0}, {X1}, {Y1}, 2, {thr}) AS s2
      FROM (SELECT pts AS frame, IMAGE_FROM_RAW(image, width, height, 1) AS img FROM pong_video))
INTO features;
----
""" + "\n".join(lines) + "\n"
(REPO / "nes-systests/function/image/ImagePong.test").write_text(test)
print(test)
