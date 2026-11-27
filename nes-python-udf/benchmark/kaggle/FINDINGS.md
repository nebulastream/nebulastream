# Kaggle NFL helmet assignment in NES: findings

Running log of the work in PLAN.md. Data and outputs are in `/data-ssd/lukas/kaggle-nfl/`.

## K_mat's single-model pipeline as reference (2026-11-26)

`uv run kmat_reference.py 57583_000082 Endzone` (TensorFlow 2.10 CPU, Python 3.9, his notebook code unchanged,
`ENSEMBLE = False`: base detector + EfficientNetV2-S detector, map model, team model).

| Video | Frames | Time | Score (impacts ×1000) | Score (unweighted) |
|---|---|---|---|---|
| 57583_000082 Endzone | 472 | 1115 s (2.4 s/frame, 128-core machine, TF CPU) | 0.9897 | 0.9667 |

Scored with `score_submission.py` (the competition's NFLAssignmentScorer, unchanged). K_mat may have trained on the
training plays; check before reading the score as a test score.

## M1: tracking positions per frame (2026-11-26)

Query: `gen_m1_test.py` (per video), UDFs: `udfs/kaggle_udfs.py`, reference: `reference_alignment.py` (notebook cells 3
and 4 unchanged, pandas 1.3.5). The systest compares every (frame, player, x_mm, y_mm) exactly.

Findings while getting there:

- **Per player, not per step.** The notebook interpolates each player between that player's own tracking rows. A first
  version packed all players of a tracking step together and lost players whose rows end early or whose timestamps
  differ (play 57584_000336). The query now builds segments per player (self-ASOF join on a (play, player) key) and
  joins each (frame, player) with the segment that starts at or before the frame.
- **After the last row** the notebook keeps the last position (its next row is a copy, one frame later); the UDF does
  the same (play 57684_001985).
- **Windows on wall-clock time can split a play** (play 57682_002630 crosses 19:00 UTC; a 1-hour tumbling window put each
  player into two windows). Grouping on the frame axis avoids it.
- NES fixes found: aggregate UDFs with two arguments of the same type failed in compiled mode (Nautilus trace point
  collision, 7da2b49bee); `time` was a reserved word after the ASOF port (622bfee10e).

**Result: all 120 training videos (60 plays × 2 views) match exactly**, 1147102 (frame, player) positions, in compiled mode
(systest, 8 processes in parallel, each video one file).

## M2: models and per-frame code in NES (2026-11-27)

Export: `export_models.py` (TensorFlow 2.10, tf2onnx 1.13, opset 15), models in `/data-ssd/lukas/kaggle-nfl/m2/onnx/`.
UDFs: `udfs/kaggle_detection.py`. Query: `queries/M2Models.test`. Checks: `check_models.py` (OpenVINO 2025.3 against
TensorFlow), `check_detection.py` (UDFs in CPython against TensorFlow), `cases/detection_diff.py` (UDFs in Codon against
CPython), `check_nes_models.py` (the NES result against TensorFlow). Video 57583_000082 Endzone, frames 1, 120, 240, 360,
470. Commit: the commit that adds this section (on 98f662ee9d). Commands (build: relwithdebinfo preset):

```
uv run export_models.py /data-ssd/lukas/kaggle-nfl/m2/onnx      # EXPORT_ONLY=det2 or mapper for one model
uv run check_models.py /data-ssd/lukas/kaggle-nfl/m2/onnx /data-ssd/lukas/kaggle-nfl/m2/onnx/tf_reference_57583_000082_Endzone.npz
uv run check_detection.py /data-ssd/lukas/kaggle-nfl/m2/onnx/tf_reference_57583_000082_Endzone.npz
uv run --with numpy python ../fuzz/codon_diff.py cases/detection_diff.py --results RESULTS.jsonl --rows 600 --timeout 1500
NES_UDF_PATH=$PWD/udfs systest -t queries/M2Models.test --workingDir /data-ssd/lukas/kaggle-nfl/m2/systest -- \
    --worker.python_udf.venv=<build>/nes-systests/systest/udf-process-venv --worker.default_query_execution.execution_mode=INTERPRETER
uv run check_nes_models.py <workingDir>/<...>_M2MODELS_1.csv <tf_reference.npz> /data-ssd/lukas/kaggle-nfl/m2/onnx/mapper
```

Each model takes the frame as the Video source gives it (uint8 RGB 720×1280):

| Model | Format | Inputs → outputs |
|---|---|---|
| det1 (det_base, stage 1) | ONNX | frame → boxes [1, 225280, 4], scores; resize to 704×1280 inside |
| det2 (det_v2s, stage 2) | ONNX | image (float32 [1, h·w·3], resized by a UDF), hw → centers, offsets (no box decoding) |
| mapper (map + team model) | SavedModel | boxes [1, N, 4], frame, helmet_size → location, simmat, teamvec |

Findings:

- **OpenVINO cannot convert every model from one format.** Its ONNX frontend rejects the `Resize` mode
  `tf_crop_and_resize` that tf2onnx makes of `CropAndResize` (map and team model). Its TensorFlow frontend has no
  `ResizeBicubic` (stage 2). NES accepts both formats, so each model uses the one that converts.
- **OpenVINO's cubic `Resize` differs from TensorFlow's `ResizeBicubic`** by up to 0.007 (of 1) at the border and 0.0006
  inside: TensorFlow takes the Keys coefficients from a table with 1024 steps. Through det2 this gave box differences up
  to 2.6 px and one score across the soft-NMS threshold. The UDF `resize_bicubic` now does the resize with TensorFlow's
  arithmetic; it equals `tf.image.resize` in every value (4 sizes), but only with y first, then x.
- **OpenVINO fails on tf2onnx's form of `tf.linspace` with a dynamic length** (box decoding of stage 2). det2 is exported
  without the decoding (`return_heatmap=True`); the UDF `decode_boxes` does it, exactly (the anchors are 2·i + 1).
- **TensorFlow's soft-NMS ignores `iou_threshold`** (`non_max_suppression_with_scores` with `soft_nms_sigma` > 0). With
  a hard cut-off, 41 of 300 synthetic cases differ. The port equals TensorFlow in the selected boxes in all 300 cases; 14
  cases have a score 1 float32 ulp off (Eigen's `exp` against the correctly rounded one).
- **The Video source gives OpenCV's pixels exactly** (`queries/M2Pixels.test`, first 10 frames, against
  `cv2.VideoCapture` + `cvtColor` of opencv-python-headless 4.6). At the video's size, the scaler flag (OpenCV: bicubic,
  NES: bilinear) has no effect.
- **Codon gaps**, fixed in the fork (local commit, not pushed; the port REF is not updated):
  - numpy float32 and float16 had no operators with a Python float (`score[k] > 0.25` did not compile). They now follow
    NumPy 2 (NEP 50: the float becomes float32 first; NumPy 1 compares in float64 and gives other results).
  - With PYTHON_COMPAT, `%` and `//` of float32 and float16 were C's fmod (0.5 % -2.5 gave 0.5, NumPy -2.0) and
    `int(np.float32("nan"))` returned a number. Now as NumPy 2.
  - Not changed: `np.int32(x)` of a NaN. NumPy raises for a Python float and casts silently for a numpy float64; in
    Codon both are one type, so the fork keeps the silent cast.
  - Check: `fuzz/cases/float32_python_float.py`, 408 rows equal to NumPy 2.2.6; the regression (`regression.sh`) has
    the status counts of E143 in all five sets.
- **NES pitfalls**, all worked around in the query:
  - `MODEL_INFERENCE` assigns the declared INPUT and OUTPUT fields by position, not by name. tf2onnx and SavedModel order
    the tensors alphabetically, so the declaration must too (a wrong order fails only at run time, or not at all when
    the sizes fit).
  - `size` is a keyword in lowercase too, and the grammar has no quoted identifiers: the mapper input is `helmet_size`.
  - UDF results are nullable, model inputs must not be: `ASSERT_NOT_NULL(udf(...))`.
  - A projection that renames a field to a name that its input already has (`SELECT frame + 1 AS fno, image AS frame`)
    fails at run time ("Field FRAME not found in record FRAME.NEW, FNO"); an inner query that renames first works.
  - `RETURNS VARSIZED BYTES` does not parse; `RETURNS VARSIZED` returns the bytes.
- **Open:** the helmet size of stage 1 is the mean of the current frame. The notebook keeps a running mean over the
  frames of a video (`HelmetSizeHist`); M4 measures the effect on the score.

**Result: the per-frame chain in NES equals TensorFlow** on the 5 frames (interpreter mode): the same stage 2 sizes and
the same helmets (count; boxes within 6.1e-05 px, conf within 9.1e-07), helmet size within 2.1e-07 (relative), mapper
outputs within 2.3e-06. The UDFs equal TensorFlow (CPython) and Codon equals CPython (606 generated cases).
