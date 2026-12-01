-- Milestone M5: the same pipeline as queries/m5/ensemble_nes.sql, written in the SQL that we would like NES to accept.
-- NES does not accept this query today. It shows the features that would make the query short and declarative:
--   1. CTEs (WITH) instead of nested subqueries;
--   2. ARRAY and STRUCT types with UNNEST and ARRAY_AGG instead of VARSIZED byte packs (pack_one, pack_add, helmets7);
--   3. PREDICT as a lateral table function, and models as values: the ensemble is a table of models, so the detectors
--      fan out with a join instead of a chain of MODEL_INFERENCE operators, one per detector;
--   4. ASOF JOIN with an explicit match condition, keyed by (play, player);
--   5. ordered aggregates (an aggregate UDF with ORDER BY) that keep a state object, in sliding windows over the frame
--      number (HOP), and a second aggregate that fuses the results of several groups;
--   6. named arguments for UDF parameters such as the soft-NMS thresholds.

-- ---------------------------------------------------------------------------------------------------------- inputs
CREATE STREAM frames (
    video_id   TEXT,         -- e.g. '57583_000082_Endzone'
    frame_no   INT,          -- 1, 2, ... per video
    image      BYTES,        -- RGB 720 x 1280
    WATERMARK FOR frame_no   -- frames arrive in order per video
);
CREATE TABLE videos (video_id TEXT PRIMARY KEY, game_play TEXT, view TEXT);
CREATE STREAM tracking (game_play TEXT, player TEXT, ts TIMESTAMP, x DOUBLE, y DOUBLE, event TEXT);

CREATE MODEL det1   FROM 'det1.onnx';
CREATE MODEL mapper FROM 'mapper.onnx' WITH (precision = 'fp32');    -- the location head underflows in FP16
CREATE TABLE ensemble (detector TEXT, model MODEL) AS
    VALUES ('v2s', MODEL 'det2_v2s.onnx'), ('v2m', MODEL 'det2_v2m.onnx'), ('v2l', MODEL 'det2_v2l.onnx');

-- ---------------------------------------------------------------------------------------------------------- query
WITH
-- The tracking rows on the frame axis of the video: est_frame = round((ts - snap) * 59.94) + 10.
snap AS (
    SELECT game_play, MIN(ts) AS snap_ts
    FROM tracking
    WHERE event = 'ball_snap'
    GROUP BY game_play
),
tracking_frames AS (
    SELECT t.game_play, t.player, t.x, t.y,
           ROUND(EXTRACT(EPOCH FROM t.ts - s.snap_ts) * 59.94) + 10 AS est_frame
    FROM tracking t JOIN snap s USING (game_play)
    WHERE t.player NOT IN ('H00', 'V00')
),
players AS (
    SELECT DISTINCT game_play, player FROM tracking_frames
),
-- Per frame: every player's last tracking row at or before the frame.
frame_tracking AS (
    SELECT f.video_id, f.frame_no,
           ARRAY_AGG(STRUCT(p.player, tr.x, tr.y) ORDER BY p.player) AS players
    FROM frames f
    JOIN videos v USING (video_id)
    JOIN players p ON p.game_play = v.game_play
    ASOF JOIN tracking_frames tr
        MATCH_CONDITION (f.frame_no >= tr.est_frame)
        ON tr.game_play = p.game_play AND tr.player = p.player
    GROUP BY f.video_id, f.frame_no
),
-- Step 1, stage 1: det1 on the frame; the zoom of stage 2 (helmets of about 25 px) and the helmet size for the mapper.
stage1 AS (
    SELECT f.video_id, f.frame_no, f.image,
           stage2_hw(d.boxes, d.scores) AS hw,
           map_size(d.boxes, d.scores)  AS helmet_size
    FROM frames f, LATERAL PREDICT(det1, f.image) AS d
),
-- Step 1, stage 2: every detector of the ensemble on the zoomed frame (one row per frame and detector), soft-NMS,
-- and the boxes back in frame coordinates. helmets: ARRAY<STRUCT<top, left, bottom, right, conf>>.
detections AS (
    SELECT s.video_id, s.frame_no, e.detector,
           stage2_boxes(p.offsets, p.centers, s.hw, score_threshold => 0.08, max_boxes => 30) AS helmets
    FROM stage1 s
    CROSS JOIN ensemble e,
    LATERAL PREDICT(e.model, s.image, s.hw) AS p
),
-- Step 2: the mapper on each detector's boxes: field position, team embedding and similarity per box.
mapped AS (
    SELECT d.video_id, d.frame_no, d.detector, d.helmets, m.location, m.teamvec, m.simmat
    FROM detections d
    JOIN stage1 s USING (video_id, frame_no),
    LATERAL PREDICT(mapper, s.image, d.helmets, s.helmet_size) AS m
),
-- Steps 3-4: registration (ICP against the tracking) and the tracker, one stateful pass per video and detector in frame
-- order. Sliding windows of 150 frames that advance by 120: each window starts from a fresh state, its first 30 frames
-- warm the state up. The aggregate returns the tracker of the window.
trackers AS (
    SELECT m.video_id, m.detector, w.window_start,
           register_and_track(m.frame_no, m.helmets, m.location, m.teamvec, m.simmat, t.players, v.view
                              ORDER BY m.frame_no) AS tracker
    FROM mapped m
    JOIN frame_tracking t USING (video_id, frame_no)
    JOIN videos v USING (video_id)
    GROUP BY m.video_id, m.detector, HOP(m.frame_no, SIZE 150, ADVANCE 120) AS w
),
-- Step 5: per window, the trackers of all detectors vote for the player labels of their boxes; weighted box fusion merges
-- the boxes and the votes, and the Hungarian algorithm assigns one label per box. Returns ARRAY<STRUCT<frame_no, label,
-- left, width, top, height>>.
fused AS (
    SELECT video_id, window_start,
           fuse_trackers(ARRAY_AGG(tracker ORDER BY detector), wbf_iou => 0.45) AS rows
    FROM trackers
    GROUP BY video_id, window_start
)
SELECT f.video_id || '_' || r.frame_no AS video_frame, r.label, r.left, r.width, r.top, r.height
FROM fused f, UNNEST(f.rows) AS r
WHERE r.frame_no >= f.window_start + 30;   -- keep the last 120 frames of each window
