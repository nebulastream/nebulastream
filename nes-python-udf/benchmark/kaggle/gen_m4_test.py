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
Run it with NES_UDF_PATH pointing to udfs/. M4_ONNX_DIR sets the directory of the models (default KAGGLE_DIR/m2/onnx),
M4_SET_DET1, M4_SET_DET2 and M4_SET_MAPPER the options of a model (CREATE MODEL ... SET (...)). With M4_DET2_RESIZE=1,
det2 takes the frame and hw and resizes on its own (export_det2_resize.py); the UDF resize_bicubic is not used.
M4_VIDEO replaces the video file (both Video sources), e.g. the video concatenated several times for throughput runs.
M4_STEPS_WINDOW=C:W runs steps 3-5 in sliding windows of W + C frames advancing by C (instead of one window per video):
each window starts from a fresh state, its first W frames warm it up, and only its last C frames are kept, so every
frame comes from exactly one window and the windows can run on different worker threads.
M4_DUMP_INPUTS=1 writes the inputs of steps 3-5 per frame as hex instead (replay_steps345.py runs them outside NES).
M4_VIDEO_PERIOD=P makes the tracking repeat every P frames (for a video concatenated M4_VIDEO_LOOPS times, default 4, from the
original of P frames); the frame time keeps rising.
M4_JOIN_TIME=1 joins the frames with the tracking table per frame (TIME clause) instead of after the whole table.
Usage: python3 gen_m4_test.py KAGGLE_DIR GAME_PLAY VIEW [MAX_FRAMES]"""

import os
import sys

kaggle, game_play, view = sys.argv[1:4]
max_frames = int(sys.argv[4]) if len(sys.argv) > 4 else 0
game_key, play_id = (int(part) for part in game_play.split("_"))
play = game_key * 1000000 + play_id
tracking = f"{kaggle}/prepared/tracking/{play}.csv"
video = os.environ.get("M4_VIDEO") or f"{kaggle}/competition/train/{game_play}_{view}.mp4"  # M4_VIDEO: another file (e.g. the video concatenated)
onnx = os.environ.get("M4_ONNX_DIR", f"{kaggle}/m2/onnx")
# Where each model runs: M4_SET_DET1, M4_SET_DET2, M4_SET_MAPPER, e.g. "'GPU' AS DEVICE, 4 AS THREADS" (CREATE MODEL ... SET (...)).
settings = {key: f"\nSET ({os.environ[f'M4_SET_{key}']})" if os.environ.get(f"M4_SET_{key}") else "" for key in ("DET1", "DET2", "MAPPER")}
here = os.path.dirname(os.path.abspath(__file__))
out_dir = os.path.join(here, "queries", "generated")
os.makedirs(out_dir, exist_ok=True)
name = f"M4Pipeline_{game_play}_{view}" + (f"_{max_frames}" if max_frames else "")
limit = f" WHERE frame < UINT64({max_frames})" if max_frames else ""

# The tracking rows with their frame on the frame axis and their player key (as milestone M1).
TE = """(SELECT play, player, x, y, frame_axis(t_ms, snap_ms) AS ets, player_key(play, player) AS pkey
          FROM (SELECT play, player, x, y, iso_ms(time) AS t_ms FROM tracking)
          INNER JOIN TABLE (SELECT play AS s_play, MIN(t_ms) AS snap_ms
                            FROM (SELECT play, iso_ms(time) AS t_ms FROM tracking WHERE event = VARSIZED('ball_snap'))
                            GROUP BY play WINDOW TUMBLING(t_ms, SIZE 1 HOUR))
          ON play = s_play)"""

# Per frame, the tracking row of each player at or before the frame (M1's segments; the registration takes the raw x and
# y of the segment start), packed into one row per frame.
# M4_VIDEO_PERIOD=P: the video is the original concatenated M4_VIDEO_LOOPS times (default 4), so the tracking repeats too.
# Event time must not go back, and all event times share one axis (frame + 100001): the tracking table holds one copy of
# the tracking per loop, shifted by k * P frames, and the ASOF key includes the loop, so frame f of loop k matches only
# copy k, that is the tracking of frame ((f - 1) mod P) + 1 of the original.
period = os.environ.get("M4_VIDEO_PERIOD")
TICKS_TS = "frame + UINT64(100001)"
if period:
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

# M4_JOIN_TIME=1: the join of the frames with the tracking table gets TIME(f_ts, t_ts), so a frame's rows are joined as soon
# as the tracking table has that frame, not only once the whole table is complete. The tracking is then grouped in one window
# per frame (1 ms on the frame-time axis), whose start is the frame's time t_ts.
join_time = os.environ.get("M4_JOIN_TIME") == "1"
TRACKING_WINDOW = "WINDOW TUMBLING(fts, SIZE 1 MS)" if join_time else "WINDOW TUMBLING(fts, SIZE 1 HOUR)"
TRACKING_TS = ", start AS t_ts" if join_time else ""
STREAM_TS = ", fno + UINT64(100000) AS f_ts" if join_time else ""
JOIN_TIME = "\n         TIME(f_ts, t_ts)" if join_time else ""

TRACKING = f"""(SELECT f_frame AS t_frame, pack_tracking(pl_player, p_x, p_y) AS packed{TRACKING_TS}
   FROM (SELECT f_frame, fts, pl_player, p_x, p_y
         FROM (SELECT f_frame, fts, pl_player, {FKEY} AS fkey
               FROM (SELECT INT64({play}) AS f_play, frame + UINT64(1) AS f_frame, {TICKS_TS} AS fts{TICKS_LOOP} FROM ticks{limit})
               INNER JOIN TABLE (SELECT play AS pl_play, player AS pl_player
                                 FROM (SELECT play, player, COUNT(x) AS c
                                       FROM {TE}
                                       GROUP BY (play, player) WINDOW TUMBLING(ets, SIZE 1 HOUR))
                                 WHERE player != VARSIZED('H00') AND player != VARSIZED('V00'))
               ON f_play = pl_play)
         ASOF JOIN TABLE ({TE_ASOF})
         ON fkey = p_key
         TIME(fts, p_ets))
   GROUP BY f_frame
   {TRACKING_WINDOW})"""

det2_resize = os.environ.get("M4_DET2_RESIZE") == "1"
DET2_INPUT = ("SELECT fno, frame, hw, helmet_size" if det2_resize
              else "SELECT fno, frame, hw, helmet_size, ASSERT_NOT_NULL(resize_bicubic(frame, hw)) AS image")
DET2_INPUTS = "frame VARSIZED, hw VARSIZED" if det2_resize else "image VARSIZED, hw VARSIZED"

steps_window = os.environ.get("M4_STEPS_WINDOW")
if steps_window:
    chunk, warm = (int(x) for x in steps_window.split(":"))
    STEPS_WINDOW = f"WINDOW SLIDING(ts, SIZE {chunk + warm} MS, ADVANCE BY {chunk} MS)"
    # ts is fno + 100000 and counts frames; the windows start at multiples of C, so their last C frames tile the frames.
    STEPS_FILTER = f"\nWHERE sub_frame + UINT64(100000) >= start + UINT64({warm})"
    STEPS_COMMENT = f"Steps 3-5 run in sliding windows of {chunk + warm} frames advancing by {chunk}; each keeps its last {chunk} frames."
else:
    STEPS_WINDOW = "WINDOW TUMBLING(ts, SIZE 1 HOUR)"
    STEPS_FILTER = ""
    STEPS_COMMENT = "Steps 3-5 run in one aggregate per video (one window holds all frames), in frame order."

dump_inputs = os.environ.get("M4_DUMP_INPUTS") == "1"

# Per frame, the models and the code between them (as milestone M2, with the 7 helmet columns of the notebook).
MODELS = f"""MODEL_INFERENCE(mapper,
  (SELECT fno, frame, helmet_size, helmets, ASSERT_NOT_NULL(mapper_boxes7(helmets)) AS boxes
   FROM (SELECT fno, frame, helmet_size, helmets7(offsets, centers, hw) AS helmets
         FROM MODEL_INFERENCE(det2,
           ({DET2_INPUT}
            FROM (SELECT fno, frame, ASSERT_NOT_NULL(stage2_hw(boxes, scores)) AS hw, ASSERT_NOT_NULL(map_size(boxes, scores)) AS helmet_size
                  FROM MODEL_INFERENCE(det1,
                    (SELECT number + UINT64(1) AS fno, pixels AS frame FROM (SELECT frame AS number, image AS pixels FROM frames{limit})))))))))"""

OUTER = (f"""# The inputs of steps 3-5 per frame, as hex (M4_DUMP_INPUTS=1, to replay steps 3-5 outside NES).
SELECT fno, hex_bytes(helmets) AS h, hex_bytes(location) AS l, hex_bytes(simmat) AS s, hex_bytes(teamvec) AS t, hex_bytes(packed) AS p
FROM (SELECT fno, helmets, location, simmat, teamvec FROM {MODELS})
INNER JOIN TABLE {TRACKING}
ON fno = t_frame
""" if dump_inputs else f"""# {STEPS_COMMENT}
SELECT sub_frame, label, box_left, box_width, box_top, box_height
FROM explode_submission(
  (SELECT start, assign_video(fno, view, helmets, location, simmat, teamvec, packed) AS sub
   FROM (SELECT fno, fno + UINT64(100000) AS ts, VARSIZED('{view}') AS view, helmets, location, simmat, teamvec, packed
         FROM (SELECT fno, helmets, location, simmat, teamvec{STREAM_TS} FROM {MODELS})
         INNER JOIN TABLE {TRACKING}
         ON fno = t_frame{JOIN_TIME})
   {STEPS_WINDOW})){STEPS_FILTER}
""")

test = f"""# name: kaggle/{name}.test
# description: Milestone M4 of the NFL helmet assignment pipeline: the whole pipeline (single model) for one video, from
# the video and the tracking file to the submission rows. Generated by gen_m4_test.py; the expected result is a placeholder.
# groups: [Kaggle]

CREATE LOGICAL SOURCE tracking(play INT64 NOT NULL, player VARSIZED NOT NULL, time VARSIZED NOT NULL, x FLOAT64 NOT NULL, y FLOAT64 NOT NULL, event VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR tracking TYPE File;
ATTACH FILE {tracking}

# The frame numbers of the video (a gray 16-pixel decode), for the tracking per frame.
CREATE LOGICAL SOURCE ticks(frame UINT64 NOT NULL);
CREATE PHYSICAL SOURCE FOR ticks TYPE Video SET('NATIVE' AS INPUT_FORMATTER."TYPE", '{video}' AS "SOURCE".URL, 'gray' AS "SOURCE".PIXEL_FORMAT, 16 AS "SOURCE".WIDTH);

CREATE LOGICAL SOURCE frames(frame UINT64 NOT NULL, image VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR frames TYPE Video SET('NATIVE' AS INPUT_FORMATTER."TYPE", '{video}' AS "SOURCE".URL);

CREATE MODEL det1 ('{onnx}/det1.onnx')
INPUT (frame VARSIZED)
OUTPUT (boxes VARSIZED, scores VARSIZED){settings['DET1']};

CREATE MODEL det2 ('{onnx}/det2.onnx')
INPUT ({DET2_INPUTS})
OUTPUT (centers VARSIZED, offsets VARSIZED){settings['DET2']};

CREATE MODEL mapper ('{onnx}/mapper')
INPUT (boxes VARSIZED, frame VARSIZED, helmet_size VARSIZED)
OUTPUT (location VARSIZED, simmat VARSIZED, teamvec VARSIZED){settings['MAPPER']};

CREATE FUNCTION iso_ms (time VARSIZED NOT NULL) RETURNS UINT64 EXECUTION INLINE ENTRYPOINT 'kaggle_udfs.iso_ms';
CREATE FUNCTION frame_axis (t_ms UINT64 NOT NULL, snap_ms UINT64 NOT NULL) RETURNS UINT64 EXECUTION INLINE ENTRYPOINT 'kaggle_udfs.frame_axis';
CREATE FUNCTION player_key (play INT64 NOT NULL, player VARSIZED NOT NULL) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_udfs.player_key';
CREATE FUNCTION player_key_loop (play INT64 NOT NULL, player VARSIZED NOT NULL, loop UINT64 NOT NULL) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_udfs.player_key_loop';
CREATE FUNCTION stage2_hw (boxes VARSIZED NOT NULL BYTES, scores VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_detection.stage2_hw';
CREATE FUNCTION map_size (boxes VARSIZED NOT NULL BYTES, scores VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_detection.map_size';
CREATE FUNCTION resize_bicubic (frame VARSIZED NOT NULL BYTES, hw VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_detection.resize_bicubic';
CREATE FUNCTION helmets7 (offsets VARSIZED NOT NULL BYTES, centers VARSIZED NOT NULL BYTES, hw VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.helmets7';
CREATE FUNCTION mapper_boxes7 (helmets VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.mapper_boxes7';
CREATE AGGREGATE FUNCTION pack_tracking (player VARSIZED NOT NULL, x FLOAT64 NOT NULL, y FLOAT64 NOT NULL) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.pack_tracking';
CREATE AGGREGATE FUNCTION assign_video (fno UINT64 NOT NULL, view VARSIZED NOT NULL, helmets VARSIZED NOT NULL BYTES, location VARSIZED NOT NULL BYTES, simmat VARSIZED NOT NULL BYTES, teamvec VARSIZED NOT NULL BYTES, tracking VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.assign_video';
CREATE FUNCTION hex_bytes (data VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.hex_bytes';
CREATE FUNCTION explode_submission (sub VARSIZED NOT NULL) RETURNS TABLE (sub_frame UINT64 NOT NULL, label VARSIZED NOT NULL, box_left INT64 NOT NULL, box_width INT64 NOT NULL, box_top INT64 NOT NULL, box_height INT64 NOT NULL) EXECUTION INLINE ENTRYPOINT 'kaggle_m4.explode_submission';

{OUTER}INTO file();
----
0 placeholder
"""

path = os.path.join(out_dir, name + ".test")
open(path, "w").write(test)
print(path)
