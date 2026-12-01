# M5 overview: K_mat's ensemble pipeline and its NES query

Part A describes what K_mat's 1st-place solution (Kaggle "NFL Health & Safety helmet assignment", 2021) computes with
the ensemble of four stage-2 detectors. Part B describes how one NES streaming query builds the same pipeline.

Sources:

- K_mat's code: `/data-ssd/lukas/kaggle-nfl/m2/kmat_notebook.py`, `/data-ssd/lukas/kaggle-nfl/weights/model/Tracker.py`,
  `/data-ssd/lukas/kaggle-nfl/weights/model/ICP_tf_team_batch.py`, `/data-ssd/lukas/kaggle-nfl/weights/model/model_detection.py`.
- NES: `/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/nes-python-udf/benchmark/kaggle/gen_m4_test.py`
  and the UDFs in `/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/nes-python-udf/benchmark/kaggle/udfs/`.

## Part A: what K_mat's ensemble pipeline computes

`test_predict_ensemble_batch` runs once per play and view (Endzone, Sideline). It reads the frames in order, with batch
size 1. Every box in every frame gets one player label (for example H23 or V45). Players `H00` and `V00` are never
labels.

```mermaid
flowchart TD
    F["Frame 720x1280"] --> D1["det1, EfficientNetV2-S at 704x1280<br/>soft-NMS"]
    D1 --> HS["HelmetSizeHist x2<br/>running mean helmet size"]
    HS --> Z["zoom so that helmets are about 25 px<br/>bicubic resize to 64-multiple size"]
    Z --> D2["det2 v2s, v2m, v2l, v2xl<br/>soft-NMS each"]
    D2 -. "per-frame WBF: commented out" .-> X["not used"]
    D2 --> LANE
    TR["Tracking, 10 Hz"] --> AL["Per frame: last row at or before the frame"]
    subgraph LANE ["For each detector i, own state"]
        M["mapper call: map model + team model"] --> TFH["TeamFeaturesHolder i"]
        TFH --> R["registration i: ICP + Hungarian, random restarts"]
        R --> T["Tracker_2_w_feature i"]
    end
    AL --> R
    HS --> M
    T --> FU["After the last frame, per frame:<br/>wbf_ensemble_reassign_player_label<br/>wbf_hangarian over 4 trackers + Hungarian"]
    FU --> OUT["Rows: video_frame, label, left, width, top, height"]
```

| Step | In | Out | State kept |
|---|---|---|---|
| det1 (`detector2stage_ensemble_batch`) | Frame, resized to 704x1280 | Boxes after soft-NMS (score > 0.10, at most 30, Gaussian sigma 0.5), scaled to 720x1280 | Two `HelmetSizeHist`: running mean of sqrt(h·w) over all boxes (`hsh`) and over boxes with score > 0.25 (`hsh_select`). Start value 20 px, count capped at 20, reset per video. |
| Zoom | `hsh` mean size s | Stage-2 size H = 64·floor(25/s·720/64), W = 64·floor(25/s·1280/64), frame resized bicubic | none |
| 4 stage-2 detectors | The same zoomed frame | Per detector: soft-NMS (score > 0.08, at most 30), boxes scaled back and clipped. `run_detection_ensemble_batch` sorts by score and drops boxes with a repeated rounded box or a rounded height or width of 1 or less. | none |
| Mapper (`run_mapping_ensemble`) | Frame, one detector's boxes, `hsh_select` size / sqrt(720·1280) | Per box: field position (x, y) in camera coordinates (map model), a 128-d team embedding, and a box-by-box similarity matrix (team model) | none in the models. The team value per box comes from that detector's `TeamFeaturesHolder` (see below). |
| Tracking alignment | Tracking CSV, `ball_snap` time | Per frame and player: x, y of the last row at or before the frame, with est_frame = round((t − t_snap)·59.94) + 10 | none. The notebook also interpolates, but the registration uses the raw x, y. |
| Registration (`preprocess_registration`, `run_registration`) | Boxes with position, team value, score. Tracking points of the frame (x, y / 20, team 1 for H). | One player per box, an xy residual per box | Per detector `params_set`: side fixed or not, base angle, last rotation angles, smoothed position, "determined" start parameters, frames without a track |
| TeamFeaturesHolder | Embeddings of registered boxes whose team agrees with the assigned player | Team value per box (softmax of dot products with the H and V means), only after 100 samples per team | Per detector: mean H and V embedding, counts |
| Tracker (`Tracker_2_w_feature`) | Boxes, labels, positions, embeddings, weight = −log(xy residual) | Track ID per box | Per detector: label, weight and IoU weight per track and frame. Box history per frame. Last 6 frames for lost tracks. |
| Final fusion | All 4 trackers, after the last frame | Final rows of each frame | none |

### Notes per step

- **Mapper.** The code calls the mapper once per detector, with the boxes of that detector (`num_map_ensemble = 1`).
  Before `TeamFeaturesHolder` has 100 samples per team, `similarity_matrix_to_team` clusters the similarity matrix
  greedily into two teams.
- **Registration.** The preprocessing raises the score of boxes that overlap a track (IoU > 0.3) by 0.1. When the
  side is fixed (see below), `prelocation` fits the tracked boxes to their last positions. This gives start parameters and removes
  boxes off the field or far from all players. The side becomes fixed when the last 5 rotation angles have a standard
  deviation below 0.075 and lie near the expected angle of the view. Boxes with a score of at least min(0.2, the
  second-best score) go into the ICP. The other boxes form a low-score set.
- **ICP.** `make_icp_inputs` draws random start values for zoom, rotation, shift, a circle search and the team sign.
  It draws 100 trials, or 40-60 random trials plus 20-30 trials from the "determined" parameters. Each trial runs 8
  iterations. Each iteration assigns boxes to players with the Hungarian algorithm, with x, y and team as coordinates.
  Then it fits 4 parameters (zoom, rotation, shift x, shift y). The trial with the lowest residual wins. A high residual starts
  a second and third run that may drop up to 2 or 4 boxes. Then the low-score boxes go greedily to the remaining
  players that are near. With fewer than 2 boxes, the frame reuses the result of the previous frame. All random
  numbers come from TensorFlow's global generator, seeded once with 111.
- **Tracker.** It matches the boxes to the boxes of the previous frame with the Hungarian algorithm. The cost is IoU,
  0.2 × embedding distance and a bonus of 0.2 for the same label. A match needs IoU > 0.3. Unmatched boxes try lost tracks
  of the last 6 frames. A match fills the gap frames with the mean box.
- **Final fusion.** For each frame, `wbf_ensemble_reassign_player_label` does this:
  1. For each tracker and each box, it sums a vote per player over the box's track: weight × 2 × 2.5^(−d). d is the
     distance in summed IoU weights (max(0.8 − IoU, 0.005)) between the track frame and this frame.
  2. `wbf_hangarian` fuses the boxes of the 4 trackers in model order. It matches each tracker's boxes to the fused
     boxes with the Hungarian algorithm on IoU. A match with IoU > 0.45 averages the boxes (score-weighted) and adds
     the vote rows. The code appends the other boxes. Each model has weight 1/4.
  3. The Hungarian algorithm assigns players to fused boxes (maximum total vote). Each player gets at most one box.
     The code drops boxes with a zero vote, rounds the boxes and removes duplicates.

**The ensemble fuses only at the end.** His code contains per-frame box fusion, but the fusion lines are comments: the averaging
of raw detector outputs in `detector2stage_ensemble_batch` (`#averaging ensemble`) and the `wbf` loop in
`run_detection_ensemble_batch` (`#WBF HERE?`). Each detector runs its own mapper call, registration, team features
and tracker. Only `wbf_ensemble_reassign_player_label` fuses the 4 trackers, after the last frame of the video.

## Part B: the same pipeline as one NES query

The query comes from `gen_m4_test.py` with `M5_MODELS=v2s,v2m,v2l,v2xl M4_DET2_RESIZE=1
M4_STITCHED=/data-ssd/lukas/kaggle-nfl/m4/stitched_all1 M4_STEPS_WINDOW=120:30`. It is in
`/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/nes-python-udf/benchmark/kaggle/queries/generated/M4Pipeline_stitched_stitched_all1.test`.
The input is the stitched input: the 120 training videos in one file. Each video is one segment with its own block of
120000 frames: fno = segment · 120000 + local frame.

```mermaid
flowchart TD
    subgraph SRC ["Sources"]
        TRK["tracking: File source, CSV"]
        TCK["ticks: Video source, gray 16 px, frame numbers only"]
        FM["frame_meta: File source, frame to fno, play, view"]
        FR["frames: Video source, RGB 720x1280"]
    end
    TRK --> SNAP["snap per segment: MIN time of ball_snap<br/>JOIN TABLE ON seg, ets = est_frame + 100000 + seg·120000"]
    SNAP --> PL["players per segment, without H00 and V00"]
    TCK --> TJ["JOIN TABLE frame_meta, TIME"]
    TJ --> FP["JOIN TABLE players ON seg<br/>one row per frame and player"]
    PL --> FP
    FP --> ASOF["ASOF JOIN TABLE tracking rows<br/>key play:player:seg, TIME fts, ets"]
    SNAP --> ASOF
    ASOF --> PT["pack_tracking per frame, 1 ms window"]
    FR --> FJ["JOIN TABLE frame_meta, TIME"]
    FJ --> D1["MODEL_INFERENCE det1"]
    D1 --> U1["stage2_hw, map_size"]
    U1 --> D2["det2_v2s, det2_v2m, det2_v2l, det2_v2xl<br/>each followed by helmets7: h0..h3"]
    D2 --> MP["mapper0..mapper3 on mapper_boxes7 of h0..h3<br/>loc, sim, team per detector"]
    MP --> PK["pack_one / pack_add: 4 parts per column"]
    PK --> J["JOIN TABLE ON fno = t_frame, TIME f_ts, t_ts"]
    PT --> J
    J --> W["GROUP BY seg, WINDOW SLIDING 150, ADVANCE 120<br/>assign_ensemble"]
    W --> EX["explode_submission<br/>keep the last 120 frames of each window"]
    EX --> SINK["file sink"]
```

### Sources

- `frames`: a Video source that decodes the stitched video (RGB, 720x1280).
- `ticks`: a second Video source on the same file (gray, 16 px wide). It gives only the frame numbers for the
  tracking side.
- `frame_meta`: a CSV with frame index, fno, play and view per frame (from `stitch_inputs.py`).
- `tracking`: the tracking CSV, with a segment column and a synthetic rising time per segment.

### Tracking alignment

1. **Snap join.** An aggregation finds the `ball_snap` time per segment. A stream-table join (`JOIN TABLE ... TIME`)
   attaches it to every tracking row. The Codon UDF `frame_axis` computes est_frame as K_mat does and moves it onto the
   frame axis (ets).
2. **Players per segment.** A `COUNT` per (segment, player) lists the players, without `H00` and `V00`. A join with
   the ticks gives one row per (frame, player).
3. **ASOF join.** `ASOF JOIN TABLE` on the key play:player:segment gives the last tracking row at or before the frame.
   The query passes the raw x and y, as his registration uses them.
4. **pack_tracking.** An aggregate UDF in a 1 ms tumbling window per frame packs the frame's players into one value:
   int32 count, float64 x and y, and the names sorted as in his table.

### Per-frame models

One row per frame goes through a chain of `MODEL_INFERENCE` operators. Codon UDFs run between them.

1. `det1` gives raw boxes and scores. The UDFs `stage2_hw` and `map_size` run stage-1 soft-NMS and compute the
   stage-2 size (int32 H, W) and the size input of the mapper.
2. `det2_v2s`, `det2_v2m`, `det2_v2l`, `det2_v2xl` run one after the other. Each takes the frame and hw and does the
   bicubic resize inside its ONNX graph. After each, `helmets7` decodes the box offsets, runs soft-NMS (0.08, at most
   30), scales and cleans the boxes as his code does. The result is the columns h0 to h3 (float32 K x 7).
3. `mapper0` to `mapper3` load the same mapper model (map and team model in one graph). Each gets
   `mapper_boxes7(h_i)`, the frame and the helmet size. The outputs are loc_i, sim_i and team_i.
4. `pack_one` and `pack_add` concatenate the 4 parts of each column into one VARSIZED value (int32 length, then the
   bytes, per part). Four columns travel on: helmets, location, simmat, teamvec.

The query runs the models on GPUs with ONNX Runtime's TensorRT provider in FP16 (`run_m5_ensemble.sh`).

### Join, steps 3-5 and output

- **Frame-tracking join.** `JOIN TABLE ... ON fno = t_frame TIME(f_ts, t_ts)` joins each frame with its packed
  tracking as soon as the tracking of that frame exists. The joins keep the sequence numbers of the stream side, and
  the window after the join gets its own watermark assigner. Without these changes, the windows closed only at the end
  of the stream.
- **Steps 3-5.** `GROUP BY seg WINDOW SLIDING(ts, SIZE 150 MS, ADVANCE BY 120 MS)`, with ts = fno + 100000 (one ms per
  frame). The aggregate UDF `assign_ensemble` sorts the window's rows by frame and calls `run_ensemble`. It creates an
  `EnsembleState`: N = 4 `VideoState` objects (mapping, registration, team features, tracker), which share one random
  stream. For each frame, it feeds detector 0 to 3 in order, as his loop does. `finish()` then calls
  `ensemble_reassign` per frame, which is the port of `wbf_ensemble_reassign_player_label` with `wbf_hangarian`.
  The port is in `kaggle_tracking.py` (Codon).
- **Output.** The table UDF `explode_submission` makes one row per box: `sub_frame, label, box_left, box_width,
  box_top, box_height`. `WHERE sub_frame + 100000 >= start + 30` drops the first 30 frames (warm-up) of each window.
  Each frame comes from exactly one window. `m4_submission.py` maps fno back to the video and frame.

### Main differences from K_mat's code

| Topic | K_mat | NES |
|---|---|---|
| Helmet size for the stage-2 zoom and the mapper | Running mean over frames (`HelmetSizeHist`) | Mean of the current frame only |
| Steps 3-5 | One pass per video, all state from frame 1 | Sliding windows of 150 frames, a fresh state per window, the first 30 frames dropped. Track votes, team features and side fixing see only the window. |
| Model precision | TensorFlow FP32 | TensorRT FP16 on GPUs (ONNX export) |
| Random numbers | TensorFlow's global generator, seeded once per run, continues across videos | A 31-bit LCG (`kaggle_random.Stream`), seeded with 111 per window, shared by the 4 detectors. On one video, the random numbers alone moved the score by about 0.002. |
| Soft-NMS, box decoding | In the TensorFlow graph | Codon UDFs with TensorFlow's float32 arithmetic |
| Input | One video at a time | All 120 videos in one stream, one segment per video |
| Errors | Catches some errors and returns the rows computed so far | Retries a failed registration once, then the UDF raises the error |

## Points to check

- `/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/nes-python-udf/benchmark/kaggle/PLAN.md`
  (section 1) and the M5 introduction in `FINDINGS.md` say that his code fuses the boxes of the 4 detectors per frame
  with weighted box fusion. His code does not do this. The query follows the code.
- In a run of one video alone, the first window holds local frames 1-109 and keeps all of them, so it has no warm-up.
  This follows from the window arithmetic (ts = fno + 100000, windows start at multiples of 120). No run checked it.
