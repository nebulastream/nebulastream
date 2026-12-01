# Kaggle NFL helmet assignment in NES: plan

Goal: run the 1st-place solution of K_mat (NFL Health & Safety helmet assignment, 2021) as NES queries, and score it
with the competition metric on the 60 training plays.

Inputs, in `/data-ssd/lukas/kaggle-nfl/`:

- `competition/`: 120 training videos (60 plays × Endzone/Sideline) and 6 test videos, H.264, 1280×720, 59.94 fps, about
  8 s each. `train_labels.csv` (ground truth: box and player per frame), `*_player_tracking.csv` (all 22 players at
  10 Hz, 25 s per play), `*_baseline_helmets.csv` (boxes of the competition's baseline detector).
- `weights/model/`: K_mat's Keras weights (`.h5`) of 5 detectors, the map model and the team model, and his code:
  `model.py`, `model_detection.py`, `ICP_tf_team_batch.py` (registration), `Tracker.py`, `similaritymat_to_binary.py`.
- `notebook/nfl-1stplace-inference.ipynb`: his inference notebook; `notebook/cell6.py` is its main cell.

## 1. What the solution does

Per play and view, in frame order:

1. **Detect helmets.** Stage 1 detects at 704×1280. A running mean of the helmet size over the last ~20 frames
   (`HelmetSizeHist`) sets the zoom of stage 2, which detects again on the zoomed frame. The submission runs 4
   detectors, each with its own steps 2-4; step 5 fuses their trackers (see M5_OVERVIEW.md); the notebook's single-model
   mode uses one.
2. **Map and team features.** The map model gives, for each box, the player's position on the field as seen from the
   camera. The team model gives a 128-value embedding for each box.
3. **Register (ICP).** A 4-parameter fit (shift x/y, rotation, zoom) matches the box positions to the tracking positions
   of the frame, with the Hungarian algorithm for the matching. It starts from the result of the previous frame.
4. **Track.** An IoU tracker with feature distance links the boxes over the frames.
5. **Reassign.** After the last frame, every box gets its player by a vote over its track, with lower weight for far
   frames, and the Hungarian algorithm solves each frame (`wbf_ensemble_reassign_player_label`).

Steps 1–2 are stateless per frame, except the running helmet size. **Steps 3–5 carry state from frame to frame** (previous
registration, angle history, adaptive thresholds, the online team features `TeamFeaturesHolder`, the tracker), and step
5 needs all frames of the play. So steps 3–5 run in one sequential pass over the frames of a play and view.

Tracking alignment (notebook cells 3–4): the snap time is the `ball_snap` event of the play;
`est_frame = round((time − snap) × 59.94) + 10`; for each player and frame, the last tracking row at or before the frame,
interpolated linearly toward the next row. Players `H00`/`V00` are skipped.

## 2. The pipeline as NES queries

```
video (Video source, one per video)          tracking (CSV, one per play, sorted by time)
   │ play, view as constants (UNION)             │
   │ frame = FRAME + 1, frame_ts = TS            ├─► Q1 snap: event = 'ball_snap' → (play, snap_ms)
   │                                             │
   │                                             ▼
   │                         Q2 tracking JOIN TABLE snap ON play → video_ms = time_ms − snap_ms + 166.8
   │                                             │
   │                         Q3 GROUP BY play, WINDOW 100 ms → one row per step: pack_step(player, x, y)
   │                                             │
   ├──────── Q4 frames ASOF JOIN TABLE steps ON play TIME(frame_ts, step_ts)          (previous step)
   │                     ASOF JOIN TABLE steps' ON play TIME(frame_ts, step_ts − 100)   (next step, for interpolation)
   │
   ├──────── Q5 per frame: MODEL_INFERENCE detector (stage 1, stage 2), map model, team model;
   │                       Codon UDFs: decode, NMS, crops, interpolation of the tracking positions
   │
   └──────── Q6 GROUP BY play, view (one window per video): aggregate UDF, lower() = steps 3–5 in frame order
                → one VARSIZED result per video → table UDF → (video_frame, label, left, width, top, height)
                → Q7 score: JOIN TABLE train_labels ON video_frame, IoU match and weighted accuracy
```

What each part uses:

| Part | NES feature | State |
|---|---|---|
| Frames | Video source (7e8bda6d8d), one per video, `UNION` with constant play/view | done |
| Snap time, video time of tracking | `JOIN TABLE` (ade7d8be46), Codon UDF for the ISO time string | done (join), UDF to write |
| One row per tracking step | aggregate UDF with VECTOR state (9b114f8bcb) | done (feature), UDF to write |
| Tracking per frame | `ASOF JOIN TABLE` twice (previous and next step) | done (join) |
| Models | `MODEL_INFERENCE` with several tensors | done (operator), models to export |
| Steps 3–5 | aggregate UDF per (play, view); Codon port of ICP, tracker, reassignment; `linear_sum_assignment` (9d3cc66b31) | port to write |
| Output rows | table UDF over the VARSIZED result | done (feature) |
| Score | `JOIN TABLE` with `train_labels`, or the competition scorer outside NES first | to write |

## 3. Work items

1. **Data preparation (outside NES, one script).** Split the tracking CSV into one file per play, sorted by time; the
   file is sorted by player (in all 60 plays), and NES event time needs rows in time order per source. The videos need
   no preparation.
2. **Alignment queries Q1–Q4.** Check against the notebook: for every frame and player, the interpolated position must
   equal `make_interpolated_tracking`. No models are needed.
3. **Model export.** Build the Keras models from `model.py` with TensorFlow (`uv run --with tensorflow --with tf2onnx`),
   load the `.h5` weights, export to ONNX, check ONNX against TensorFlow on sample frames. Open points:
   - `crop_and_resize` inside the map and team models (tf2onnx maps it to `RoiAlign`/`CropAndResize`; to check).
   - Stage 2 has a variable input size; NES allows one dynamic dimension per input, so a fixed padded size.
   - Soft-NMS: export without it and run NMS in Codon.
   - The running helmet size (`HelmetSizeHist`) depends on previous frames: first version uses the size of the current
     frame; measure the difference.
4. **Codon port of steps 3–5.**
   - `ICP_tf_team_batch.py`: TensorFlow (316 `tf.` calls) → numpy.
   - `Tracker.py`: pandas → numpy and plain containers.
   - `similaritymat_to_binary.py`, `wbf_ensemble_reassign_player_label`: numpy already.
   - Differential test against the original code in CPython (with TensorFlow) on recorded per-frame inputs, as for the
     ML suite (`codon_diff.py`).
5. **Q6 and the output.** The aggregate UDF gets one row per frame (boxes, map positions, team features, tracking of the
   previous and next step as bytes) and runs the port in frame order. One play and view is about 470 frames ×
   22 boxes × 128 floats ≈ 5 MB of state.
6. **Score.** First the competition's `NFLAssignmentScorer` outside NES on the NES output; later in NES (Q7).

## 4. Milestones

| # | Result | Needs |
|---|---|---|
| M1 | Q1–Q4: tracking positions per frame equal to the notebook | items 1, 2 |
| M2 | ONNX models equal to TensorFlow; per-frame outputs of Q5 equal to TensorFlow | item 3 |
| M3 | Codon port of steps 3–5 equal to the original on recorded inputs | item 4 |
| M4 | Full pipeline, single model, 60 training plays, score next to the notebook's single-model score | items 5, 6 |
| M5 | Ensemble of 4 detectors; time per play | M4 |

M1 and M3 do not depend on M2: M3 can record its inputs by running K_mat's notebook code once in CPython.

## 5. Open points

- **Window per video.** Q6 needs all frames of a play and view in one group. For files, a tumbling window longer than any
  video, keyed by (play, view), closes at end of stream. For a live stream, a play needs an end signal: a session window
  (on branch `ls/nexmark-coverage-clean`, not ported) or a gap in the frames.
- **Ensemble.** 4 detectors × the whole chain is 4× the work in Q5 and Q6; M4 uses one model.
- **Time per play.** K_mat's notebook reports seconds per play on a GPU; NES runs OpenVINO on the CPU. M5 measures it.
- **Test plays.** The 3 test plays have no labels, so scores come from the 60 training plays. K_mat may have trained his
  models on these plays; then the scores are too high. Check his training data before comparing scores.
