-- Milestone M5: the NES query of the ensemble (v2s, v2m, v2l) over the stitched training videos, as gen_m4_test.py writes it
-- (M5_MODELS=v2s,v2m,v2l M4_DET2_RESIZE=1 M4_STITCHED=... M4_STEPS_WINDOW=120:30). Paths are those of the M5 runs.

CREATE LOGICAL SOURCE tracking(play INT64 NOT NULL, player VARSIZED NOT NULL, time VARSIZED NOT NULL, x FLOAT64 NOT NULL, y FLOAT64 NOT NULL, event VARSIZED NOT NULL, seg UINT64 NOT NULL);
CREATE PHYSICAL SOURCE FOR tracking TYPE File;
ATTACH FILE /data-ssd/lukas/kaggle-nfl/m4/stitched_all1/tracking.csv

# The frame numbers of the video (a gray 16-pixel decode), for the tracking per frame.
CREATE LOGICAL SOURCE ticks(frame UINT64 NOT NULL);
CREATE PHYSICAL SOURCE FOR ticks TYPE Video SET('NATIVE' AS INPUT_FORMATTER."TYPE", '/data-ssd/lukas/kaggle-nfl/m4/stitched_all1/stitched.mp4' AS "SOURCE".URL, 'gray' AS "SOURCE".PIXEL_FORMAT, 16 AS "SOURCE".WIDTH);

# Per frame of the stitched video: its number on the frame axis, its play and its view (stitch_inputs.py).
CREATE LOGICAL SOURCE frame_meta(frame UINT64 NOT NULL, fno UINT64 NOT NULL, play INT64 NOT NULL, view VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR frame_meta TYPE File;
ATTACH FILE /data-ssd/lukas/kaggle-nfl/m4/stitched_all1/frame_meta.csv

CREATE LOGICAL SOURCE frames(frame UINT64 NOT NULL, image VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR frames TYPE Video SET('NATIVE' AS INPUT_FORMATTER."TYPE", '/data-ssd/lukas/kaggle-nfl/m4/stitched_all1/stitched.mp4' AS "SOURCE".URL);

CREATE MODEL det1 ('/data-ssd/lukas/kaggle-nfl/m5/onnx-m5/det1.onnx')
INPUT (frame VARSIZED)
OUTPUT (boxes VARSIZED, scores VARSIZED);

CREATE MODEL det2_v2s ('/data-ssd/lukas/kaggle-nfl/m5/onnx-det2-v2s/det2.onnx')
INPUT (frame VARSIZED, hw VARSIZED)
OUTPUT (centers VARSIZED, offsets VARSIZED);

CREATE MODEL det2_v2m ('/data-ssd/lukas/kaggle-nfl/m5/onnx-det2-v2m/det2.onnx')
INPUT (frame VARSIZED, hw VARSIZED)
OUTPUT (centers VARSIZED, offsets VARSIZED);

CREATE MODEL det2_v2l ('/data-ssd/lukas/kaggle-nfl/m5/onnx-det2-v2l/det2.onnx')
INPUT (frame VARSIZED, hw VARSIZED)
OUTPUT (centers VARSIZED, offsets VARSIZED);

CREATE MODEL mapper0 ('/data-ssd/lukas/kaggle-nfl/m5/onnx-m5/mapper')
INPUT (boxes VARSIZED, frame VARSIZED, helmet_size VARSIZED)
OUTPUT (location VARSIZED, simmat VARSIZED, teamvec VARSIZED);

CREATE MODEL mapper1 ('/data-ssd/lukas/kaggle-nfl/m5/onnx-m5/mapper')
INPUT (boxes VARSIZED, frame VARSIZED, helmet_size VARSIZED)
OUTPUT (location VARSIZED, simmat VARSIZED, teamvec VARSIZED);

CREATE MODEL mapper2 ('/data-ssd/lukas/kaggle-nfl/m5/onnx-m5/mapper')
INPUT (boxes VARSIZED, frame VARSIZED, helmet_size VARSIZED)
OUTPUT (location VARSIZED, simmat VARSIZED, teamvec VARSIZED);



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
CREATE AGGREGATE FUNCTION assign_ensemble (fno UINT64 NOT NULL, view VARSIZED NOT NULL, helmets VARSIZED NOT NULL BYTES, location VARSIZED NOT NULL BYTES, simmat VARSIZED NOT NULL BYTES, teamvec VARSIZED NOT NULL BYTES, tracking VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.assign_ensemble';
CREATE FUNCTION pack_one (data VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.pack_one';
CREATE FUNCTION pack_add (packed VARSIZED NOT NULL BYTES, data VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.pack_add';
CREATE FUNCTION hex_bytes (data VARSIZED NOT NULL BYTES) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.hex_bytes';
CREATE FUNCTION frame_boxes (sub VARSIZED NOT NULL, start UINT64 NOT NULL, wend UINT64 NOT NULL, warm UINT64 NOT NULL) RETURNS TABLE (b_frame UINT64 NOT NULL, b_boxes VARSIZED NOT NULL) EXECUTION INLINE ENTRYPOINT 'kaggle_m4.frame_boxes';
CREATE FUNCTION draw_boxes (image VARSIZED NOT NULL BYTES, boxes VARSIZED NOT NULL, width UINT64 NOT NULL, height UINT64 NOT NULL) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'kaggle_m4.draw_boxes';
CREATE FUNCTION explode_submission (sub VARSIZED NOT NULL) RETURNS TABLE (sub_frame UINT64 NOT NULL, label VARSIZED NOT NULL, box_left INT64 NOT NULL, box_width INT64 NOT NULL, box_top INT64 NOT NULL, box_height INT64 NOT NULL) EXECUTION INLINE ENTRYPOINT 'kaggle_m4.explode_submission';

# Steps 3-5 run in sliding windows of 150 frames advancing by 120; each keeps its last 120 frames.
SELECT sub_frame, label, box_left, box_width, box_top, box_height
FROM explode_submission(
  (SELECT start, assign_ensemble(fno, view, helmets, location, simmat, teamvec, packed) AS sub
   FROM (SELECT fno, fno + UINT64(100000) AS ts, view, fno / UINT64(120000) AS seg, helmets, location, simmat, teamvec, packed
         FROM (SELECT fno, view, helmets, location, simmat, teamvec, fno + UINT64(100000) AS f_ts FROM (SELECT fno, view, pack_add(pack_add(pack_one(h0), h1), h2) AS helmets, pack_add(pack_add(pack_one(loc0), loc1), loc2) AS location, pack_add(pack_add(pack_one(sim0), sim1), sim2) AS simmat, pack_add(pack_add(pack_one(team0), team1), team2) AS teamvec
 FROM (SELECT fno, view, frame, helmet_size, h0, h1, h2, loc0, sim0, team0, loc1, sim1, team1, location AS loc2, simmat AS sim2, teamvec AS team2
 FROM MODEL_INFERENCE(mapper2, (SELECT fno, view, frame, helmet_size, h0, h1, h2, loc0, sim0, team0, loc1, sim1, team1, ASSERT_NOT_NULL(mapper_boxes7(h2)) AS boxes FROM (SELECT fno, view, frame, helmet_size, h0, h1, h2, loc0, sim0, team0, location AS loc1, simmat AS sim1, teamvec AS team1
 FROM MODEL_INFERENCE(mapper1, (SELECT fno, view, frame, helmet_size, h0, h1, h2, loc0, sim0, team0, ASSERT_NOT_NULL(mapper_boxes7(h1)) AS boxes FROM (SELECT fno, view, frame, helmet_size, h0, h1, h2, location AS loc0, simmat AS sim0, teamvec AS team0
 FROM MODEL_INFERENCE(mapper0, (SELECT fno, view, frame, helmet_size, h0, h1, h2, ASSERT_NOT_NULL(mapper_boxes7(h0)) AS boxes FROM (SELECT fno, view, frame, hw, helmet_size, h0, h1, helmets7(offsets, centers, hw) AS h2
 FROM MODEL_INFERENCE(det2_v2l, (SELECT fno, view, frame, hw, helmet_size, h0, h1 FROM (SELECT fno, view, frame, hw, helmet_size, h0, helmets7(offsets, centers, hw) AS h1
 FROM MODEL_INFERENCE(det2_v2m, (SELECT fno, view, frame, hw, helmet_size, h0 FROM (SELECT fno, view, frame, hw, helmet_size, helmets7(offsets, centers, hw) AS h0
 FROM MODEL_INFERENCE(det2_v2s, (SELECT fno, view, frame, hw, helmet_size FROM (SELECT fno, view, frame, ASSERT_NOT_NULL(stage2_hw(boxes, scores)) AS hw, ASSERT_NOT_NULL(map_size(boxes, scores)) AS helmet_size
 FROM MODEL_INFERENCE(det1, (SELECT fno, view, pixels AS frame FROM (SELECT frame AS number, image AS pixels FROM frames)
                     INNER JOIN TABLE (SELECT frame AS m_frame, fno, view FROM frame_meta) ON number = m_frame TIME(number, m_frame))))))))))))))))))))))))
         INNER JOIN TABLE (SELECT f_frame AS t_frame, pack_tracking(pl_player, p_x, p_y) AS packed, start AS t_ts
   FROM (SELECT f_frame, fts, pl_player, p_x, p_y
         FROM (SELECT f_frame, fts, pl_player, player_key_loop(f_play, pl_player, f_seg) AS fkey
               FROM (SELECT f_play, fno AS f_frame, fno + UINT64(100000) AS fts, fno / UINT64(120000) AS f_seg
                     FROM (SELECT frame AS t_index FROM ticks)
                     INNER JOIN TABLE (SELECT frame AS m_frame, fno, play AS f_play FROM frame_meta)
                     ON t_index = m_frame
                     TIME(t_index, m_frame))
               INNER JOIN TABLE (SELECT seg AS pl_seg, player AS pl_player
                                 FROM (SELECT seg, player, COUNT(x) AS c
                                       FROM (SELECT play, player, x, y, seg, frame_axis(t_ms, snap_ms) + seg * UINT64(120000) AS ets, player_key(play, player) AS pkey
          FROM (SELECT play, player, x, y, seg, iso_ms(time) AS t_ms FROM tracking)
          INNER JOIN TABLE (SELECT seg AS s_seg, MIN(t_ms) AS snap_ms, start AS s_ts
                            FROM (SELECT seg, iso_ms(time) AS t_ms FROM tracking WHERE event = VARSIZED('ball_snap'))
                            GROUP BY seg WINDOW TUMBLING(t_ms, SIZE 1 HOUR))
          ON seg = s_seg
          TIME(t_ms, s_ts))
                                       GROUP BY (seg, player) WINDOW TUMBLING(ets, SIZE 120000 MS))
                                 WHERE player != VARSIZED('H00') AND player != VARSIZED('V00'))
               ON f_seg = pl_seg)
         ASOF JOIN TABLE (SELECT player_key_loop(play, player, seg) AS p_key, ets AS p_ets, x AS p_x, y AS p_y FROM (SELECT play, player, x, y, seg, frame_axis(t_ms, snap_ms) + seg * UINT64(120000) AS ets, player_key(play, player) AS pkey
          FROM (SELECT play, player, x, y, seg, iso_ms(time) AS t_ms FROM tracking)
          INNER JOIN TABLE (SELECT seg AS s_seg, MIN(t_ms) AS snap_ms, start AS s_ts
                            FROM (SELECT seg, iso_ms(time) AS t_ms FROM tracking WHERE event = VARSIZED('ball_snap'))
                            GROUP BY seg WINDOW TUMBLING(t_ms, SIZE 1 HOUR))
          ON seg = s_seg
          TIME(t_ms, s_ts)))
         ON fkey = p_key
         TIME(fts, p_ets))
   GROUP BY f_frame
   WINDOW TUMBLING(fts, SIZE 1 MS))
         ON fno = t_frame
         TIME(f_ts, t_ts))
   GROUP BY seg
   WINDOW SLIDING(ts, SIZE 150 MS, ADVANCE BY 120 MS)))
WHERE sub_frame + UINT64(100000) >= start + UINT64(30)
INTO file();
