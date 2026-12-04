# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Writes the systest of milestone M4 for one video: the whole pipeline (single model) as one NES query, from the video and
the tracking file to the submission rows. The expected result is a placeholder: m4_submission.py turns the result file
into a submission and score_submission.py scores it. The test goes to queries/generated/ (not committed: absolute paths).
Run it with --udf-import-path udfs (systest). M4_ONNX_DIR sets the directory of the models (default KAGGLE_DIR/m2/onnx). With M4_DET2_RESIZE=1,
det2 takes the frame and hw and resizes on its own (export_det2_resize.py); the UDF resize_bicubic is not used.
M4_VIDEO replaces the video file (both Video sources), e.g. the video concatenated several times for throughput runs.
M4_STEPS_WINDOW=C:W runs steps 3-5 in sliding windows of W + C frames advancing by C (instead of one window per video):
each window starts from a fresh state, its first W frames warm it up, and only its last C frames are kept, so every
frame comes from exactly one window and the windows can run on different worker threads.
M4_DUMP_INPUTS=1 writes the inputs of steps 3-5 per frame as hex instead (replay_steps345.py runs them outside NES).
M4_VIDEO_PERIOD=P makes the tracking repeat every P frames (for a video concatenated M4_VIDEO_LOOPS times, default 4, from the
original of P frames); the frame time keeps rising.
M4_JOIN_TIME=1 joins the frames with the tracking table per frame (TIME clause) instead of after the whole table.
M4_LIVE=URL sends the video with the boxes drawn in to the Video sink at URL (e.g. tcp://0.0.0.0:9999?listen=1) instead of the
submission rows.
M4_STITCHED=DIR runs the long input of stitch_inputs.py (all videos, one segment per video and loop; implies M4_JOIN_TIME).
M5_MODELS=v2s,v2m runs K_mat's ensemble (milestone M5): det1 (KAGGLE_DIR/m5/onnx-m5), one stage-2 detector per name
(KAGGLE_DIR/m5/onnx-det2-NAME-grid, m5_det2_grid.py, which takes its input size as the lengths of gh and gw), and the mapper in two
models (KAGGLE_DIR/m5/onnx-mapper-split, m5_mapper_split.py): the part without the boxes once per frame, and the head once per
detector. Steps 3-5 get packs with one part per detector (assign_ensemble).
M5_UDF_EXECUTION=INLINE|IN_PROCESS|OUT_OF_PROCESS (ensemble only) gives all scalar UDFs this execution. Steps 3-5 are then a small aggregate
that collects the window (collect_window) and a scalar UDF that does the work (assign_window), because aggregate and table UDFs are
always INLINE. Without it, all UDFs are INLINE and steps 3-5 are one aggregate.
M5_UDF_COMPILED=1 (with IN_PROCESS or OUT_OF_PROCESS): the Python functions run the code that Codon compiled (udfs/compiled_udfs.py).
M5_UDF_NUMPY=1 (with IN_PROCESS or OUT_OF_PROCESS): the Python functions are the ones written for NumPy (udfs/kaggle_numpy.py).
M4_GPU=N runs the models of the ensemble on the GPU, with N calls of each at the same time.
Usage: python3 gen_m4_test.py KAGGLE_DIR GAME_PLAY VIEW [MAX_FRAMES]"""

import os
import re
import sys

kaggle, game_play, view = sys.argv[1:4]
max_frames = int(sys.argv[4]) if len(sys.argv) > 4 else 0
# M4_STITCHED=DIR: the long input of stitch_inputs.py (many videos, one segment per video and loop) instead of one video.
stitched = os.environ.get("M4_STITCHED")
SEGMENT_FRAMES = 120000  # as stitch_inputs.py
if stitched:
    tracking = f"{stitched}/tracking.csv"
    video = os.environ.get("M4_VIDEO") or f"{stitched}/stitched.mp4"
else:
    game_key, play_id = (int(part) for part in game_play.split("_"))
    play = game_key * 1000000 + play_id
    tracking = f"{kaggle}/prepared/tracking/{play}.csv"
    video = os.environ.get("M4_VIDEO") or f"{kaggle}/competition/train/{game_play}_{view}.mp4"  # M4_VIDEO: another file (e.g. the video concatenated)
onnx = os.environ.get("M4_ONNX_DIR", f"{kaggle}/m2/onnx")
gpu_calls = int(os.environ.get("M4_GPU", "0"))


def model_options(precision, shapes=""):
    """The options of a model of the ensemble: on the GPU, its precision and the shapes of its dynamic inputs (M4_GPU), else none."""
    if not gpu_calls:
        return ""
    return f"\nSET ('GPU' AS DEVICE, {gpu_calls} AS THREADS, '{precision}' AS PRECISION" + (f", '{shapes}' AS SHAPES)" if shapes else ")")


here = os.path.dirname(os.path.abspath(__file__))
out_dir = os.path.join(here, "queries", "generated")
os.makedirs(out_dir, exist_ok=True)
name = (f"M4Pipeline_stitched_{os.path.basename(os.path.normpath(stitched))}" if stitched
        else f"M4Pipeline_{game_play}_{view}") + (f"_{max_frames}" if max_frames else "")
limit = f" WHERE frame < UINT64({max_frames})" if max_frames else ""

# The tracking rows with their frame on the frame axis and their player key (as milestone M1).
TE = """(SELECT play, player, x, y, frame_axis(t_ms, snap_ms) AS ets, player_key(play, player) AS pkey
          FROM (SELECT play, player, x, y, iso_ms(time) AS t_ms FROM tracking)
          INNER JOIN TABLE (SELECT play AS s_play, MIN(t_ms) AS snap_ms
                            FROM (SELECT play, iso_ms(time) AS t_ms FROM tracking WHERE event = VARSIZED('ball_snap'))
                            GROUP BY play WINDOW TUMBLING(t_ms, SIZE 1 HOUR))
          ON play = s_play)"""

if stitched:
    # The tracking of each segment, on the segment's block of the frame axis; the snap per segment. The TIME clauses here and on
    # the frame_meta joins release rows as soon as their segment's snap (or frame's meta row) is known, instead of holding the
    # whole input until the table side has ended.
    TE = f"""(SELECT play, player, x, y, seg, frame_axis(t_ms, snap_ms) + seg * UINT64({SEGMENT_FRAMES}) AS ets, player_key(play, player) AS pkey
          FROM (SELECT play, player, x, y, seg, iso_ms(time) AS t_ms FROM tracking)
          INNER JOIN TABLE (SELECT seg AS s_seg, MIN(t_ms) AS snap_ms, start AS s_ts
                            FROM (SELECT seg, iso_ms(time) AS t_ms FROM tracking WHERE event = VARSIZED('ball_snap'))
                            GROUP BY seg WINDOW TUMBLING(t_ms, SIZE 1 HOUR))
          ON seg = s_seg
          TIME(t_ms, s_ts))"""

# Per frame, the tracking row of each player at or before the frame (M1's segments; the registration takes the raw x and
# y of the segment start), packed into one row per frame.
# M4_VIDEO_PERIOD=P: the video is the original concatenated M4_VIDEO_LOOPS times (default 4), so the tracking repeats too.
# Event time must not go back, and all event times share one axis (frame + 100001): the tracking table holds one copy of
# the tracking per loop, shifted by k * P frames, and the ASOF key includes the loop, so frame f of loop k matches only
# copy k, that is the tracking of frame ((f - 1) mod P) + 1 of the original.
period = os.environ.get("M4_VIDEO_PERIOD")
TICKS_TS = "frame + UINT64(100001)"
TICKS = f"SELECT INT64({play}) AS f_play, frame + UINT64(1) AS f_frame, {{TICKS_TS}}{{TICKS_LOOP}} FROM ticks{limit}" if not stitched else ""
PLAYERS = f"""(SELECT play AS pl_play, player AS pl_player
                                 FROM (SELECT play, player, COUNT(x) AS c
                                       FROM {TE}
                                       GROUP BY (play, player) WINDOW TUMBLING(ets, SIZE 1 HOUR))
                                 WHERE player != VARSIZED('H00') AND player != VARSIZED('V00'))"""
PLAYERS_ON = "f_play = pl_play"
if stitched:
    # Each frame's play and segment come from frame_meta; the players and the ASOF key are per segment.
    TICKS = f"""SELECT f_play, fno AS f_frame, fno + UINT64(100000) AS fts, fno / UINT64({SEGMENT_FRAMES}) AS f_seg
                     FROM (SELECT frame AS t_index FROM ticks{limit})
                     INNER JOIN TABLE (SELECT frame AS m_frame, fno, play AS f_play FROM frame_meta)
                     ON t_index = m_frame
                     TIME(t_index, m_frame)"""
    FKEY = "player_key_loop(f_play, pl_player, f_seg)"
    TE_ASOF = f"SELECT player_key_loop(play, player, seg) AS p_key, ets AS p_ets, x AS p_x, y AS p_y FROM {TE}"
    PLAYERS = f"""(SELECT seg AS pl_seg, player AS pl_player
                                 FROM (SELECT seg, player, COUNT(x) AS c
                                       FROM {TE}
                                       GROUP BY (seg, player) WINDOW TUMBLING(ets, SIZE {SEGMENT_FRAMES} MS))
                                 WHERE player != VARSIZED('H00') AND player != VARSIZED('V00'))"""
    PLAYERS_ON = "f_seg = pl_seg"
elif period:
    P = int(period)
    loops = int(os.environ.get("M4_VIDEO_LOOPS", "4"))
    TICKS_LOOP = f", frame / UINT64({P}) AS f_loop"
    FKEY = "player_key_loop(f_play, pl_player, f_loop)"
    TE_ASOF = "\n         UNION\n         ".join(
        f"SELECT player_key_loop(play, player, UINT64({k})) AS p_key, ets + UINT64({k * P}) AS p_ets, x AS p_x, y AS p_y FROM {TE}"
        for k in range(loops))
else:
    TICKS_LOOP = ""
    FKEY = "player_key(f_play, pl_player)"
    TE_ASOF = f"SELECT pkey AS p_key, ets AS p_ets, x AS p_x, y AS p_y FROM {TE}"

if not stitched:
    TICKS = TICKS.format(TICKS_TS=f"{TICKS_TS} AS fts", TICKS_LOOP=TICKS_LOOP)

# M4_JOIN_TIME=1: the join of the frames with the tracking table gets TIME(f_ts, t_ts), so a frame's rows are joined as soon
# as the tracking table has that frame, not only once the whole table is complete. The tracking is then grouped in one window
# per frame (1 ms on the frame-time axis), whose start is the frame's time t_ts.
join_time = os.environ.get("M4_JOIN_TIME") == "1" or bool(stitched)
TRACKING_WINDOW = "WINDOW TUMBLING(fts, SIZE 1 MS)" if join_time else "WINDOW TUMBLING(fts, SIZE 1 HOUR)"
TRACKING_TS = ", start AS t_ts" if join_time else ""
STREAM_TS = ", fno + UINT64(100000) AS f_ts" if join_time else ""
JOIN_TIME = "\n         TIME(f_ts, t_ts)" if join_time else ""

TRACKING = f"""(SELECT f_frame AS t_frame, pack_tracking(pl_player, p_x, p_y) AS packed{TRACKING_TS}
   FROM (SELECT f_frame, fts, pl_player, p_x, p_y
         FROM (SELECT f_frame, fts, pl_player, {FKEY} AS fkey
               FROM ({TICKS})
               INNER JOIN TABLE {PLAYERS}
               ON {PLAYERS_ON})
         ASOF JOIN TABLE ({TE_ASOF})
         ON fkey = p_key
         TIME(fts, p_ets))
   GROUP BY f_frame
   {TRACKING_WINDOW})"""

det2_resize = os.environ.get("M4_DET2_RESIZE") == "1"
# In the stitched input, each frame's view comes from frame_meta and travels with the frame.
V = ", view" if stitched else ""
DET2_INPUT = (f"SELECT fno{V}, frame, hw, helmet_size" if det2_resize
              else f"SELECT fno{V}, frame, hw, helmet_size, ASSERT_NOT_NULL(resize_bicubic(frame, hw)) AS image")
DET2_INPUTS = "frame VARSIZED, hw VARSIZED" if det2_resize else "image VARSIZED, hw VARSIZED"

steps_window = os.environ.get("M4_STEPS_WINDOW")
# In the stitched input, steps 3-5 run per segment (GROUP BY seg), so a tracker run never spans two videos.
STEPS_GROUP = "GROUP BY seg\n   " if stitched else ""
if steps_window:
    chunk, warm = (int(x) for x in steps_window.split(":"))
    STEPS_WINDOW = f"{STEPS_GROUP}WINDOW SLIDING(ts, SIZE {chunk + warm} MS, ADVANCE BY {chunk} MS)"
    # ts is fno + 100000 and counts frames; the windows start at multiples of C, so their last C frames tile the frames.
    STEPS_FILTER = f"\nWHERE sub_frame + UINT64(100000) >= start + UINT64({warm})"
    STEPS_COMMENT = f"Steps 3-5 run in sliding windows of {chunk + warm} frames advancing by {chunk}; each keeps its last {chunk} frames."
elif stitched:
    STEPS_WINDOW = f"{STEPS_GROUP}WINDOW TUMBLING(ts, SIZE {SEGMENT_FRAMES} MS)"
    STEPS_FILTER = ""
    STEPS_COMMENT = "Steps 3-5 run in one aggregate per segment (one window holds the segment's frames), in frame order."
else:
    STEPS_WINDOW = "WINDOW TUMBLING(ts, SIZE 1 HOUR)"
    STEPS_FILTER = ""
    STEPS_COMMENT = "Steps 3-5 run in one aggregate per video (one window holds all frames), in frame order."

# M4_SLICES=S:W:N:H (ensemble): steps 3-5 in two levels (udfs/kaggle_slices.py). Slices of S frames with W warm-up frames do the registration, and windows of N
# frames (a multiple of S) that advance by S run the tracker and the vote over it. A window gives the rows of one slice: the last one that has H slices after it.
slices = os.environ.get("M4_SLICES")
if slices:
    if not steps_window or not os.environ.get("M5_MODELS") or not os.environ.get("M5_UDF_EXECUTION"):
        sys.exit("M4_SLICES needs M4_STEPS_WINDOW (not used then), M5_MODELS and M5_UDF_EXECUTION")
    SLICE, SLICE_WARM, COMBINED, AHEAD = (int(x) for x in slices.split(":"))
    SLICE_SPLIT = os.environ.get("M5_UDF_EXECUTION") != "INLINE"
    if COMBINED % SLICE != 0 or AHEAD * SLICE >= COMBINED:
        sys.exit("M4_SLICES: N must be a multiple of S and more than H * S")

dump_inputs = os.environ.get("M4_DUMP_INPUTS") == "1"

# Per frame, the models and the code between them (as milestone M2, with the 7 helmet columns of the notebook).
FRAMES = ("SELECT fno, view, pixels AS frame FROM (SELECT frame AS number, image AS pixels FROM frames{limit})\n"
          "                     INNER JOIN TABLE (SELECT frame AS m_frame, fno, view FROM frame_meta) ON number = m_frame TIME(number, m_frame)").format(limit=limit) if stitched \
    else f"SELECT number + UINT64(1) AS fno, pixels AS frame FROM (SELECT frame AS number, image AS pixels FROM frames{limit})"
ensemble = [m for m in os.environ.get("M5_MODELS", "").split(",") if m]
if gpu_calls and not ensemble:
    sys.exit("M4_GPU needs the models of the ensemble (M5_MODELS)")
if ensemble:
    onnx = f"{kaggle}/m5/onnx-m5"
    det2_resize = True
    DET2_INPUT = f"SELECT fno{V}, frame, hw, helmet_size"


def ensemble_models():
    """The ensemble per frame: det1, then det2 of each detector (its helmets as h<i>), then the mapper on each detector's
    helmets (loc<i>, sim<i>, team<i>), then the packs."""
    query = f"""(SELECT fno{V}, frame, ASSERT_NOT_NULL(stage2_hw(boxes, scores)) AS hw, ASSERT_NOT_NULL(map_size(boxes, scores)) AS helmet_size
 FROM MODEL_INFERENCE(det1, ({FRAMES})))"""
    kept = []
    for i, name in enumerate(ensemble):
        cols = "".join(f", h{j}" for j in range(i))
        grid = ", ASSERT_NOT_NULL(stage2_gh(hw)) AS gh, ASSERT_NOT_NULL(stage2_gw(hw)) AS gw"
        query = f"""(SELECT fno{V}, frame, hw, helmet_size{cols}, helmets7(offsets, centers, hw) AS h{i}
 FROM MODEL_INFERENCE(det2_{name}, (SELECT fno{V}, frame, hw{grid}, helmet_size{cols} FROM {query})))"""
    hs = "".join(f", h{j}" for j in range(len(ensemble)))
    query = f"""(SELECT fno{V}, frame, helmet_size{hs}, map_xy, map_rgb
 FROM MODEL_INFERENCE(mapper_shared, (SELECT fno{V}, frame, helmet_size{hs} FROM {query})))"""
    for i in range(len(ensemble)):
        done = "".join(f", loc{j}, sim{j}, team{j}" for j in range(i))
        query = f"""(SELECT fno{V}, frame, helmet_size, map_xy, map_rgb{hs}{done}, location AS loc{i}, simmat AS sim{i}, teamvec AS team{i}
 FROM MODEL_INFERENCE(mapper{i}, (SELECT fno{V}, frame, helmet_size, map_xy, map_rgb{hs}{done}, ASSERT_NOT_NULL(mapper_boxes7(h{i})) AS boxes FROM {query})))"""

    def pack(prefix):
        expression = f"pack_one({prefix}0)"
        for j in range(1, len(ensemble)):
            expression = f"pack_add({expression}, {prefix}{j})"
        return expression

    return (f"(SELECT fno{V}, {pack('h')} AS helmets, {pack('loc')} AS location, {pack('sim')} AS simmat, "
            f"{pack('team')} AS teamvec\n FROM {query})")


MODELS = ensemble_models() if ensemble else f"""MODEL_INFERENCE(mapper,
  (SELECT fno{V}, frame, helmet_size, helmets, ASSERT_NOT_NULL(mapper_boxes7(helmets)) AS boxes
   FROM (SELECT fno{V}, frame, helmet_size, helmets7(offsets, centers, hw) AS helmets
         FROM MODEL_INFERENCE(det2,
           ({DET2_INPUT}
            FROM (SELECT fno{V}, frame, ASSERT_NOT_NULL(stage2_hw(boxes, scores)) AS hw, ASSERT_NOT_NULL(map_size(boxes, scores)) AS helmet_size
                  FROM MODEL_INFERENCE(det1,
                    ({FRAMES}))))))))"""

ASSIGN = "assign_ensemble" if ensemble else "assign_video"
udf_execution = os.environ.get("M5_UDF_EXECUTION")
if udf_execution and not ensemble:
    sys.exit("M5_UDF_EXECUTION needs the models of the ensemble (M5_MODELS)")
VIEW_COLUMN = "view" if stitched else f"VARSIZED('{view}') AS view"
SEG_COLUMN = f", fno / UINT64({SEGMENT_FRAMES}) AS seg" if stitched else ""
# M4_LIVE=URL: instead of the submission rows, the video with the boxes drawn in goes to the Video sink at URL (e.g.
# tcp://0.0.0.0:9999?listen=1; watch with `ffplay tcp://HOST:9999`). A second video source on the same file gives the pixels;
# they join the boxes of their frame (frame_boxes: one row per frame that a steps window keeps, also without boxes) per frame.
live = os.environ.get("M4_LIVE")
WARM = warm if steps_window else 0
VIEW_FRAMES = ("SELECT fno, image FROM (SELECT frame AS v_index, image FROM view_frames{limit})\n"
               "           INNER JOIN TABLE (SELECT frame AS m_frame, fno FROM frame_meta) ON v_index = m_frame TIME(v_index, m_frame)").format(limit=limit) \
    if stitched else f"SELECT frame + UINT64(1) AS fno, image FROM view_frames{limit}"
LIVE = f"""# The video with the boxes of steps 3-5 drawn in, live to the Video sink.
SELECT fno, draw_boxes(image, b_boxes, UINT64(1280), UINT64(720)) AS image
FROM (SELECT fno, image, fno + UINT64(100000) AS v_ts FROM ({VIEW_FRAMES}))
INNER JOIN TABLE (SELECT b_frame, b_boxes, b_frame + UINT64(100000) AS b_ts
                  FROM frame_boxes(
                    (SELECT {ASSIGN}(fno, view, helmets, location, simmat, teamvec, packed) AS sub, start, "END" AS wend, UINT64({WARM}) AS warm
                     FROM (SELECT fno, fno + UINT64(100000) AS ts, {VIEW_COLUMN}{SEG_COLUMN}, helmets, location, simmat, teamvec, packed
                           FROM (SELECT fno{V}, helmets, location, simmat, teamvec{STREAM_TS} FROM {MODELS})
                           INNER JOIN TABLE {TRACKING}
                           ON fno = t_frame{JOIN_TIME})
                     {STEPS_WINDOW})))
ON fno = b_frame
TIME(v_ts, b_ts)
""" if live else ""

OUTER = (f"""# The inputs of steps 3-5 per frame, as hex (M4_DUMP_INPUTS=1, to replay steps 3-5 outside NES).
SELECT fno, hex_bytes(helmets) AS h, hex_bytes(location) AS l, hex_bytes(simmat) AS s, hex_bytes(teamvec) AS t, hex_bytes(packed) AS p
FROM (SELECT fno, helmets, location, simmat, teamvec FROM {MODELS})
INNER JOIN TABLE {TRACKING}
ON fno = t_frame
""" if dump_inputs else f"""# {STEPS_COMMENT}
SELECT sub_frame, label, box_left, box_width, box_top, box_height
FROM explode_submission(
  (SELECT start, {"ASSERT_NOT_NULL(assign_window(win)) AS sub FROM (SELECT start, collect_window" if udf_execution else ASSIGN}(fno, view, helmets, location, simmat, teamvec, packed) AS {"win" if udf_execution else "sub"}
   FROM (SELECT fno, fno + UINT64(100000) AS ts, {VIEW_COLUMN}{SEG_COLUMN}, helmets, location, simmat, teamvec, packed
         FROM (SELECT fno{V}, helmets, location, simmat, teamvec{STREAM_TS} FROM {MODELS})
         INNER JOIN TABLE {TRACKING}
         ON fno = t_frame{JOIN_TIME})
   {STEPS_WINDOW}){")" if udf_execution else ""}){STEPS_FILTER}
""")
if slices and not live and not dump_inputs:
    # Table UDFs exist only as INLINE: with another execution, register_slice is a scalar UDF, and slice_rows makes the rows of register_rows.
    SLICE_ROWS = (f"slice_rows((SELECT seg, s_start, UINT64({SLICE}) AS s_size, ASSERT_NOT_NULL(register_slice(win, s_start + UINT64({SLICE_WARM}))) AS slice_part\n"
                  f"                     FROM (SELECT seg, start AS s_start, ") if SLICE_SPLIT else \
        f"register_rows((SELECT seg, start AS s_start, UINT64({SLICE_WARM}) AS s_warm, UINT64({SLICE}) AS s_size, "
    # register_rows gives the time of a slice (its start + 2) and an empty row past the end of the window, so a window closes when its last slice comes.
    OUTER = f"""# Steps 3-5 in slices of {SLICE} frames with {SLICE_WARM} warm-up frames, combined over {COMBINED} frames ({AHEAD} slices after the one that gives rows).
SELECT sub_frame, label, box_left, box_width, box_top, box_height
FROM explode_submission(
  (SELECT ASSERT_NOT_NULL(combine_slices(slices, c_start + UINT64({COMBINED + SLICE_WARM - SLICE - AHEAD * SLICE}), c_start + UINT64({COMBINED + SLICE_WARM - AHEAD * SLICE}))) AS sub
   FROM (SELECT start AS c_start, collect_slices(s_ts, part) AS slices
         FROM (SELECT seg, s_ts, part
               FROM {SLICE_ROWS}collect_window(fno, view, helmets, location, simmat, teamvec, packed) AS win
                     FROM (SELECT fno, fno + UINT64(100000) AS ts, {VIEW_COLUMN}{SEG_COLUMN or ", UINT64(0) AS seg"}, helmets, location, simmat, teamvec, packed
                           FROM (SELECT fno{V}, helmets, location, simmat, teamvec{STREAM_TS} FROM {MODELS})
                           INNER JOIN TABLE {TRACKING}
                           ON fno = t_frame{JOIN_TIME})
                     GROUP BY seg
                     WINDOW SLIDING(ts, SIZE {SLICE + SLICE_WARM} MS, ADVANCE BY {SLICE} MS)){")" if SLICE_SPLIT else ""}))
         GROUP BY seg
         WINDOW SLIDING(s_ts, SIZE {COMBINED} MS, ADVANCE BY {SLICE} MS))))
"""
RESULT = "" if live else "0 placeholder\n"  # the Video sink writes no result file
if live:
    OUTER = LIVE
    SINK = f"Video('{live}' AS \"SINK\".URL, 'NATIVE' AS \"SINK\".OUTPUT_FORMAT)"
    VIEW_SOURCE = f"""# The pixels for the live video (M4_LIVE), decoded a second time.
CREATE LOGICAL SOURCE view_frames(frame UINT64 NOT NULL, image VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR view_frames TYPE Video SET('NATIVE' AS INPUT_FORMATTER."TYPE", '{video}' AS "SOURCE".URL);

"""
else:
    SINK = "file()"
    VIEW_SOURCE = ""

if ensemble:
    DET2_MODELS = "".join(f"""CREATE MODEL det2_{name} ('{kaggle}/m5/onnx-det2-{name}-grid/det2.onnx')
INPUT (frame VARSIZED, gh VARSIZED, gw VARSIZED)
OUTPUT (centers VARSIZED, offsets VARSIZED){model_options("FP16", "gh:3,25,35;gw:5,45,62")};

""" for name in ensemble) + f"""CREATE MODEL mapper_shared ('{kaggle}/m5/onnx-mapper-split/shared.onnx')
INPUT (frame VARSIZED, helmet_size VARSIZED)
OUTPUT (map_xy VARSIZED, map_rgb VARSIZED){model_options("FP32")};

""" + "".join(f"""CREATE MODEL mapper{i} ('{kaggle}/m5/onnx-mapper-split/head.onnx')
INPUT (frame VARSIZED, boxes VARSIZED, helmet_size VARSIZED, map_xy VARSIZED, map_rgb VARSIZED)
OUTPUT (location VARSIZED, simmat VARSIZED, teamvec VARSIZED){model_options("FP32", "boxes:1x1x4,1x22x4,1x128x4")};

""" for i in range(len(ensemble)))
else:
    DET2_MODELS = f"""CREATE MODEL det2 ('{onnx}/det2.onnx')
INPUT ({DET2_INPUTS})
OUTPUT (centers VARSIZED, offsets VARSIZED);

CREATE MODEL mapper ('{onnx}/mapper')
INPUT (boxes VARSIZED, frame VARSIZED, helmet_size VARSIZED)
OUTPUT (location VARSIZED, simmat VARSIZED, teamvec VARSIZED);
"""
TRACKING_SEG = ", seg UINT64 NOT NULL" if stitched else ""
FRAME_META = f"""# Per frame of the stitched video: its number on the frame axis, its play and its view (stitch_inputs.py).
CREATE LOGICAL SOURCE frame_meta(frame UINT64 NOT NULL, fno UINT64 NOT NULL, play INT64 NOT NULL, view VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR frame_meta TYPE File;
ATTACH FILE {stitched}/frame_meta.csv

""" if stitched else ""
test = f"""# name: kaggle/{name}.test
# description: Milestone M4 of the NFL helmet assignment pipeline: the whole pipeline (single model) for one video, from
# the video and the tracking file to the submission rows. Generated by gen_m4_test.py; the expected result is a placeholder.
# groups: [Kaggle]

CREATE LOGICAL SOURCE tracking(play INT64 NOT NULL, player VARSIZED NOT NULL, time VARSIZED NOT NULL, x FLOAT64 NOT NULL, y FLOAT64 NOT NULL, event VARSIZED NOT NULL{TRACKING_SEG});
CREATE PHYSICAL SOURCE FOR tracking TYPE File;
ATTACH FILE {tracking}

# The frame numbers of the video (a gray 16-pixel decode), for the tracking per frame.
CREATE LOGICAL SOURCE ticks(frame UINT64 NOT NULL);
CREATE PHYSICAL SOURCE FOR ticks TYPE Video SET('NATIVE' AS INPUT_FORMATTER."TYPE", '{video}' AS "SOURCE".URL, 'gray' AS "SOURCE".PIXEL_FORMAT, 16 AS "SOURCE".WIDTH);

{FRAME_META}{VIEW_SOURCE}CREATE LOGICAL SOURCE frames(frame UINT64 NOT NULL, image VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR frames TYPE Video SET('NATIVE' AS INPUT_FORMATTER."TYPE", '{video}' AS "SOURCE".URL);

CREATE MODEL det1 ('{onnx}/det1.onnx')
INPUT (frame VARSIZED)
OUTPUT (boxes VARSIZED, scores VARSIZED){model_options("FP16")};

{DET2_MODELS}

CREATE FUNCTION iso_ms (time VARSIZED NOT NULL) RETURNS UINT64 EXECUTION INLINE ENTRYPOINT 'kaggle_udfs.iso_ms';
CREATE FUNCTION frame_axis (t_ms UINT64 NOT NULL, snap_ms UINT64 NOT NULL) RETURNS UINT64 EXECUTION INLINE ENTRYPOINT 'kaggle_udfs.frame_axis';
CREATE FUNCTION player_key (play INT64 NOT NULL, player VARSIZED NOT NULL) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_udfs.player_key';
CREATE FUNCTION player_key_loop (play INT64 NOT NULL, player VARSIZED NOT NULL, loop UINT64 NOT NULL) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_udfs.player_key_loop';
CREATE FUNCTION stage2_hw (boxes VARSIZED NOT NULL BYTES, scores VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_detection.stage2_hw';
CREATE FUNCTION stage2_gh (hw VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_detection.stage2_gh';
CREATE FUNCTION stage2_gw (hw VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_detection.stage2_gw';
CREATE FUNCTION map_size (boxes VARSIZED NOT NULL BYTES, scores VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_detection.map_size';
CREATE FUNCTION resize_bicubic (frame VARSIZED NOT NULL BYTES, hw VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_detection.resize_bicubic';
CREATE FUNCTION helmets7 (offsets VARSIZED NOT NULL BYTES, centers VARSIZED NOT NULL BYTES, hw VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.helmets7';
CREATE FUNCTION mapper_boxes7 (helmets VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.mapper_boxes7';
CREATE AGGREGATE FUNCTION pack_tracking (player VARSIZED NOT NULL, x FLOAT64 NOT NULL, y FLOAT64 NOT NULL) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.pack_tracking';
CREATE AGGREGATE FUNCTION assign_video (fno UINT64 NOT NULL, view VARSIZED NOT NULL, helmets VARSIZED NOT NULL BYTES, location VARSIZED NOT NULL BYTES, simmat VARSIZED NOT NULL BYTES, teamvec VARSIZED NOT NULL BYTES, tracking VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.assign_video';
CREATE AGGREGATE FUNCTION assign_ensemble (fno UINT64 NOT NULL, view VARSIZED NOT NULL, helmets VARSIZED NOT NULL BYTES, location VARSIZED NOT NULL BYTES, simmat VARSIZED NOT NULL BYTES, teamvec VARSIZED NOT NULL BYTES, tracking VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.assign_ensemble';
CREATE FUNCTION pack_one (data VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.pack_one';
CREATE FUNCTION pack_add (packed VARSIZED NOT NULL BYTES, data VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.pack_add';
CREATE FUNCTION hex_bytes (data VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.hex_bytes';
CREATE FUNCTION frame_boxes (sub VARSIZED NOT NULL, start UINT64 NOT NULL, wend UINT64 NOT NULL, warm UINT64 NOT NULL) RETURNS TABLE (b_frame UINT64 NOT NULL, b_boxes VARSIZED NOT NULL) EXECUTION INLINE ENTRYPOINT 'kaggle_m4.frame_boxes';
CREATE FUNCTION draw_boxes (image VARSIZED NOT NULL BYTES, boxes VARSIZED NOT NULL, width UINT64 NOT NULL, height UINT64 NOT NULL) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.draw_boxes';
CREATE FUNCTION explode_submission (sub VARSIZED NOT NULL) RETURNS TABLE (sub_frame UINT64 NOT NULL, label VARSIZED NOT NULL, box_left INT64 NOT NULL, box_width INT64 NOT NULL, box_top INT64 NOT NULL, box_height INT64 NOT NULL) EXECUTION INLINE ENTRYPOINT 'kaggle_m4.explode_submission';

{OUTER}INTO {SINK};
----
{RESULT}"""

if udf_execution:
    arguments = "fno UINT64 NOT NULL, view VARSIZED NOT NULL, " + ", ".join(
        f"{column} VARSIZED NOT NULL BYTES" for column in ("helmets", "location", "simmat", "teamvec", "tracking"))
    window_udfs = f"""CREATE AGGREGATE FUNCTION collect_window ({arguments}) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.collect_window';
CREATE FUNCTION assign_window (win VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.assign_window';
"""
    if slices:
        window_udfs = window_udfs.split("\n")[0] + """
CREATE FUNCTION register_rows (win VARSIZED NOT NULL BYTES, s_start UINT64 NOT NULL, s_warm UINT64 NOT NULL, s_size UINT64 NOT NULL) RETURNS TABLE (s_ts UINT64 NOT NULL, part VARSIZED NOT NULL) EXECUTION INLINE ENTRYPOINT 'kaggle_slices.register_rows';
CREATE AGGREGATE FUNCTION collect_slices (s_ts UINT64 NOT NULL, part VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_slices.collect_slices';
CREATE FUNCTION combine_slices (slices VARSIZED NOT NULL BYTES, first UINT64 NOT NULL, last UINT64 NOT NULL) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_slices.combine_slices';
"""
        if SLICE_SPLIT:
            window_udfs = re.sub("CREATE FUNCTION register_rows .*", """CREATE FUNCTION register_slice (win VARSIZED NOT NULL BYTES, first UINT64 NOT NULL) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_slices.register_slice';
CREATE FUNCTION slice_rows (slice_part VARSIZED NOT NULL BYTES, s_start UINT64 NOT NULL, s_size UINT64 NOT NULL) RETURNS TABLE (s_ts UINT64 NOT NULL, part VARSIZED NOT NULL) EXECUTION INLINE ENTRYPOINT 'kaggle_slice_rows.slice_rows';""", window_udfs)
    test = test.replace("CREATE FUNCTION pack_one ", window_udfs + "CREATE FUNCTION pack_one ", 1)
    # The query does not use these; as INLINE UDFs they would only cost compile time.
    unused = ("assign_video", "assign_ensemble", "hex_bytes", "resize_bicubic", "frame_boxes", "draw_boxes")
    lines = [line for line in test.split("\n") if not line.startswith(tuple(f"CREATE {kind}{f}" for kind in ("FUNCTION ", "AGGREGATE FUNCTION ") for f in unused))]
    module = "compiled_udfs" if os.environ.get("M5_UDF_COMPILED") == "1" else "kaggle_numpy" if os.environ.get("M5_UDF_NUMPY") == "1" else None
    if module:
        lines = [re.sub(r"ENTRYPOINT '[a-z0-9_]+\.", f"ENTRYPOINT '{module}.", line)
                 if line.startswith("CREATE FUNCTION") and "RETURNS TABLE" not in line else line for line in lines]
    test = "\n".join(line.replace("EXECUTION INLINE", f"EXECUTION {udf_execution}")
                     if line.startswith("CREATE FUNCTION") and "RETURNS TABLE" not in line else line for line in lines)

path = os.path.join(out_dir, name + (f"_{udf_execution.lower()}" if udf_execution else "") + ".test")
open(path, "w").write(test)
print(path)
