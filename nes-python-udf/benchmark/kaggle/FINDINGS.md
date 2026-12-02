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

## M3: steps 3-5 (registration, tracking, reassignment) ported (2026-11-27)

Port: `udfs/kaggle_tracking.py` (plain Python and numpy, Codon-compatible), random numbers `udfs/kaggle_random.py`.
Reference: `record_m3.py` runs K_mat's notebook code (single model) on 57583_000082 Endzone and records per frame what
steps 3-5 get from the models (detector helmets, mapper outputs, tracking) and the labels they give, plus the submission.
`convert_m3_record.py` turns the recording into an npz and a binary file (`/data-ssd/lukas/kaggle-nfl/m3/`).
Checks: `check_m3_port.py` (port in CPython against K_mat), `cases/tracking_diff.py` (Codon against CPython; the inputs
file comes from `cases/make_tracking_diff_inputs.py`). Commands:

```
uv run record_m3.py 57583_000082 Endzone          # 1161 s, TensorFlow on the CPU
uv run convert_m3_record.py /data-ssd/lukas/kaggle-nfl/m3/record_57583_000082_Endzone.pkl /data-ssd/lukas/kaggle-nfl/m3/record_57583_000082_Endzone.npz
uv run check_m3_port.py /data-ssd/lukas/kaggle-nfl/m3/record_57583_000082_Endzone.npz 57583_000082 OUT.csv
python3 cases/make_tracking_diff_inputs.py /data-ssd/lukas/kaggle-nfl/m3/record_57583_000082_Endzone.bin
uv run --python 3.12 --with numpy==2.2.6 --with scipy==1.15.3 python ../fuzz/codon_diff.py cases/tracking_diff.py --results R.jsonl --timeout 2000
```

Findings:

- **Random numbers.** K_mat's ICP draws with `tf.random.uniform/normal`, whose streams a port cannot reproduce. The
  reference replaces these two calls in his ICP module with a 31-bit LCG (TensorFlow's float32 scaling, Box-Muller), and
  runs `make_icp_inputs` without its `tf.function` (eagerly), so that the draws come in program order; the port draws the
  same numbers in the same order. With this change his code scores 0.9874 (unweighted 0.9595) on the video, with
  TensorFlow's random numbers 0.9897 (0.9667): the random numbers alone move the score by about 0.002.
- **His registration uses the raw tracking position** (`x`, `y` of the tracking row at or before the frame), not the
  interpolated one that the notebook also computes. M4 must pass the segment start values of the M1 query.
- **The ICP is chaotic at near-ties.** Given the port's ICP inputs, his TensorFlow ICP picks the same assignment in 471 of
  472 frames; the one difference (frame 57) is a swap of two players with residuals 0.15 % apart. Bit-level differences
  of the inputs (TensorFlow graph against eager, BLAS kernels that depend on the memory alignment, Codon's own arithmetic)
  flip such frames: the CPython port gives another answer at frame 336 depending on how the arrays were loaded.
- Port details that decide labels: the tracker dicts keep insertion order (a re-tracked earlier frame goes to the end);
  K_mat's re-tracking loop indexes the remaining boxes with the original list after its first round (kept as it is); sets
  of ints are sorted where his code iterates them (CPython's order for small ints).
- **Codon fork fixes** (local commit b2bdd23, not pushed): `np.max`/`np.min` over an axis raised for a (3, 0) array; the
  numpy fusion pass broadcast a dimension of 1 with one of 0 to 1 (an IoU matrix against no boxes came out (n, 1)).
  Regression cases `fuzz/cases/empty_axis_reduce.py`, `fuzz/cases/fused_empty_broadcast.py`.
- **Codon gaps worked around:** fields that start as `None`, `[]` or `{}` need class annotations (then every field of the
  class does), an `Optional` must be unwrapped before numpy arithmetic (typed identity functions), list literals cannot mix
  float32 and float; `open(..., "rb").read()` returns `str`. NES UDFs cannot read files (`fopen` is not in the ABI), so
  the test passes the recording as a BYTES argument. `str(arr.dtype)` prints `<class 'float32'>` (NumPy: `float32`).
- `codon_diff.py` has a new header key `codon-fuzz-row-timeout` (the CPython reference had a fixed 5 s per row).

**Result** (labels of each frame before the reassignment; submission scored with the competition scorer):

| | frames equal to K_mat | submission rows equal | score (impacts ×1000) | unweighted |
|---|---|---|---|---|
| K_mat, LCG random numbers | 472 | 8990 | 0.9874 | 0.9595 |
| port, CPython (npz input) | 457 (first difference 336) | 8955 of 8988 | 0.9875 | 0.9597 |
| port, Codon | 460 (first difference 211) | — | 0.9872 | 0.9585 |

The differing frames are near-ties of the ICP (frame 211: the two best trials 0.6 % apart; 336: K_mat's own TensorFlow
ICP gives either answer). The CPython port takes 86 s for steps 3-5 of the 472 frames (the time of the Codon port in this
test is not measured apart from compilation).

## M3 timing: K_mat's code, the Codon UDF and a Sinkhorn model (2026-11-27)

Work: steps 3-5 of the 472 recorded frames of 57583_000082 Endzone (no models, no video decoding), the same random
numbers. Machine: AMD EPYC 7742 (128 threads), otherwise idle. Steps 3-5 include the final reassignment; "registration"
is run_registration (his) / `_register` (port): ICP and the code around it.

- His code: `time_kmat_m3.py` replays his notebook loop with the recorded detector and mapper outputs and a dummy video;
  its submission equals the recorded one in every round (the replay is faithful). TensorFlow 2.10, `tf.function`.
- Port: `cases/tracking_bench.py` (codon_diff.py runs it in CPython and as a Codon UDF in NES's runner; 3 rounds).
- Sinkhorn model: `export_sinkhorn_icp.py` writes his ICP iterations with Sinkhorn instead of the Hungarian assignment
  (which a model cannot contain: his code calls SciPy through tf.numpy_function) as a SavedModel; `sinkhorn_m3.py` runs the
  port with these iterations in OpenVINO 2025.3 (the runtime of NES), the final hard assignment per trial, the choice of
  the trial and the drop passes in the port (CPython). OpenVINO converts neither `tf.linalg.solve` (MatrixSolve) nor
  `tf.eye` (MatrixDiagV3): the model solves the 4x4 system with an unrolled Cholesky, so his ICP would not convert as
  written either.

| Variant | steps 3-5 | registration | frames equal to K_mat | score (impacts ×1000) | unweighted |
|---|---|---|---|---|---|
| His code (CPython + TensorFlow) | 111-117 s | 53-57 s | 472 (reference) | 0.9874 | 0.9595 |
| Port, CPython + NumPy | 84.0 s | 72.5 s | 457 | 0.9875 | 0.9597 |
| Port, Codon UDF | 34.9 s | 33.7 s | 460 | 0.9872 | 0.9585 |
| Sinkhorn model (OpenVINO), ε = 0.001 | 185 s | 173 s (model 165 s, 675 calls) | 383 | 0.9869 | 0.9576 |
| Sinkhorn model, ε = 0.003 | 190 s | 178 s | 359 | 0.9758 | 0.9218 |
| Sinkhorn model, ε = 0.01 | 187 s | 175 s | 356 | 0.9431 | 0.9335 |

Times: 3 rounds each (his code, port), the range or the mean (spread below 1 % for the port); the Sinkhorn runs once
per ε, twice in all (equal within 1 %). TensorFlow and OpenVINO use many threads, NumPy and Codon one.

- **Codon is 3.2× faster than his code** for steps 3-5, but only 1.6× in the registration, where it spends 97 % of its
  time; the CPython port is slower than his TensorFlow ICP there (72.5 s against 55 s). The Codon ICP is the place to
  optimize (not profiled yet: candidates are the assignment solver shim and per-trial loops over small arrays).
- **The Sinkhorn model is the slowest variant:** 0.25 s per call, also warm with one fixed shape (276 ms; 431 ms with one
  OpenVINO thread). Each call runs 8 × 100 sequential Sinkhorn steps on tensors of 60 trials × 21 × 23; the cost per loop
  step dominates, not the arithmetic.
- **Accuracy depends on ε:** with ε = 0.001 the score is close to his (0.9869 against 0.9874), but fewer frames agree
  (383 of 472): the soft assignment changes the path of the fit, not only near-ties. Larger ε loses up to 0.04.

**Where the Codon UDF spends its time** (`cases/tracking_bench.py` run directly in the runner; timers of
`kaggle_tracking.PROFILE`, 3 rounds):

- Compilation, once before the first frame: 93 s (parse 17 s, type checking and Codon compile 39 s, LLVM optimization
  18 s), then 18 s JIT. Not part of the 35 s.
- Per round (36 s): the assignment solver (the Codon shim of SciPy's linear_sum_assignment) 22 s in 404267 calls, 54 µs
  per call; the 4x4 solves 0.6 s in 346390 calls; the random ICP inputs 0.1 s; the rest of the ICP (small numpy
  operations: transforms, distances, per-trial loops) about 12 s.
- SciPy's C implementation needs 18 µs per call for 21x22 (with the Python call): the shim is at least 3× slower and
  takes 62 % of the time. It is the first thing to speed up.

**SciPy's C++ solver instead of the Codon port.** The shim's wrapper built `-float("inf")` from the string "inf" for
every matrix element (36 µs of the 67 µs per 21x22 call); the algorithm itself took 26 µs (SciPy's C++: about 17 µs with
the Python call). The shim now calls SciPy's own `rectangular_lsap.cpp` (SciPy 1.15.3, BSD-3, vendored unchanged in
`nes-python-udf/functions/third_party/scipy`), which the UDF runtime provides as `nes_linear_sum_assignment`.

- `cases/lsa_diff.py`: 2006 rows equal to SciPy (ties, infinities, rectangular, maximize).
- The port: the same labels and a byte-identical submission as with the Codon solver (460 frames equal to K_mat).
- Time of steps 3-5 in Codon: **18.2 s** (was 35 s); the assignment solver 5.2 s in 404267 calls (13 µs per call with
  the conversion and the timers; was 22 s).
- Compile time unchanged: 95 s plus 18 s JIT. The solver port was a small part of it; what takes the compile time is not
  measured yet.

**What takes the compile time.** UDFs of growing size, compiled by the runner (PYTHON_COMPAT), seconds:

| UDF | total | "parse" (incl. type check) | "compile" (IR, passes, codegen) | LLVM opt | JIT |
|---|---|---|---|---|---|
| empty | 2.3 | 0.3 | 0.4 | 0.3 | 0.3 |
| numpy | 9.1 | 2.8 | 0.8 | 0.5 | 0.5 |
| numpy + SciPy solver | 9.8 | 3.0 | 0.9 | 0.7 | 0.5 |
| import the port, call nothing | 8.6 | 2.7 | 0.6 | 0.4 | 0.4 |
| ICP only | 41.0 | 9.3 | 13.0 | 7.2 | 6.7 |
| tracker only | 41.6 | 8.6 | 16.3 | 7.5 | 6.2 |
| whole port | 97.2 | 16.7 | 41.2 | 17.6 | 17.3 |

- Importing numpy costs about 7 s once; only the functions that a UDF uses cost more (Codon compiles what is used).
- Codon's own timers (`NES_CODON_DEBUG=t`, new: passes Codon's debug flags as `CODON_DEBUG` does) for the whole port:
  the numpy fusion pass `core-numpy-fusion` 24.6 s of the 40.6 s "compile" phase (it generates fused kernels and type
  checks them while it runs), LLVM optimization 16.9 s, capture analysis 5.0 s, constant folding 3.5 s.
- Without the fusion pass (`NES_CODON_DISABLED_PASSES=core-numpy-fusion`, new): compile 65.8 s instead of 95.4 s, JIT
  15.3 s instead of 17.3 s (32 s less per query); steps 3-5 take 19.2-19.5 s instead of 18.1-18.3 s (6 % slower; arrays
  of 22 x 24 gain little from fusion); the submission is identical. The default is unchanged (fusion on).
- The phases of NES's log do not add up to the total: plugin loading, the second bitcode round trip and the module
  isolation are not listed (about 20 s for the whole port; not broken down yet).

**How much code Codon compiles.** The fork's `codon build -llvm` (fork b2bdd23, stdlib on CODON_PATH, the port and the
compat modules copied next to a driver that calls `time_recording`); `-debug` emits the specialized functions before
inlining, `-release` after LLVM optimization:

| Program | Python code lines | functions before inlining | LLVM instructions before / after | type check | "compile" release / debug | LLVM opt release |
|---|---|---|---|---|---|---|
| empty | 2 | 551 | 10,102 / 32 | 1.3 s | 0.7 / 0.07 s | 0.4 s |
| small numpy | 4 | 1,408 | 23,742 / 1,356 | 4.7 s | 1.8 / 0.2 s | 1.1 s |
| whole port | 1,390 (85 functions, 14 classes) | 7,091 | 285,695 / 115,881 | 19.5 s | 56.6 / 2.3 s | 31.8 s |

- The stdlib has 71,581 lines (numpy 42,988), the compat modules 1,557; only what the program uses is type checked.
- Codon specializes each generic function per argument type: the 85 functions of the port become about 5,700 functions
  more than a small numpy program, about 200 LLVM instructions per line of the port.
- Without `-release` the "compile" phase takes 2.3 s instead of 56.6 s: the time is in the release IR passes (fusion,
  folding, capture analysis), not in the translation of 7,091 functions.

**Which specializations the port needs.** The 7,091 functions of the `-debug` IR above, grouped by their source
function (names without type arguments):

| Part | functions | LLVM instructions |
|---|---|---|
| numpy element-wise loop engine (`ndarray._loop` and its helpers) | 1,835 | 122,638 (43 %) |
| other stdlib (tuples, closures, gc, strings) | 2,886 | 53,487 |
| numpy ndarray, indexing, routines, reductions, ufunc, rest | 2,266 | 90,441 |
| the port | 104 | 19,128 |

- The 7,091 functions come from 971 source functions; 142 source functions have 10 or more specializations.
- Only 1,106 functions (2,448 instructions, 1 %) are exact duplicates of another body (tiny constructors). The other
  specializations are different code, as their types differ.
- The loop engine has 112 top-level specializations, one per array expression with a different operation, dtypes or
  number of dimensions: 30 distinct array-type signatures, 38 operations. About 1,100 instructions and 16 helper functions
  per specialization; the helpers (broadcast_shapes, all_contiguous, min_dim) depend only on the shapes but are
  specialized for each full argument tuple.
- dtypes of these 112: float32 61, float64 33, int 7, float64 mixed with float32 6, bool 4, other 1.

**Compile-time reduction (Codon fork branch `compile-time`, local commits on b2bdd23).** Five fork changes and one NES
change; each result checked against the earlier output (identical submission, identical tracking_diff output).

| Fork commit | Change | Effect |
|---|---|---|
| 2645582 | `translateStmts` translates only the functions with pending realizations (it visited every function of the cache, for each kernel that the fusion pass realizes) | fusion pass 24 s -> 5 s |
| db9a116 | `ndarray._loop` helpers as module-level functions of shapes and strides (nested functions of the arrays were specialized per operation and dtype) | loop engine 122,638 -> 53,626 LLVM instructions; type check 19.5 -> 15.3 s |
| d27e7dc | capture analysis: the reachable blocks of a block once per analysis | capture analysis 10.6 -> 8.0 s |
| 7b4d053 | `getClassFields` copies only the fields of a tuple | type check 15.5 -> 14.1 s |
| fd43161 | `Module::removeTypes`: one pass (NES removed the types of each UDF one by one, each a search of the type list) | 7 s less in NES |

NES change: `PythonUdfFilesystem.cpp` returns to the base state with `removeTypes`.

- Codon CLI (`codon build -release`, the port with a driver, fork binary): 124 s -> 82 s (type check 19.9 -> 14.1 s, IR
  passes 55.5 -> 25.7 s, LLVM 33.3 -> 28.7 s).
- NES runner (`fc_g_full`, PYTHON_COMPAT): compile 91.1 s -> 48.3 s, JIT 17.1 s -> 16.0 s, so 108 s -> 64 s until the
  UDF runs. Steps 3-5 per round: 19.0-20.6 s before, 18.2-18.4 s after. Chart: /data-ssd/lukas/kaggle-nfl/m3/plots/m3_compile_reduction.png.
- Codon test suite (codon_test, 640 tests): the same 225 failures with and without the changes; 188 of them are the
  barebones tests, which fail because `_nes_spec_extras` (fork commit ea79dc2) calls `str.endswith`; 9 are NumPy tests
  that already fail at b2bdd23.
- Not changed: NES's port points at a local tarball of fd43161 (the fork commits are not pushed; GitHub's tarball has
  another SHA512).
- Seen in the NES profile, not compile time: during the UDF's run, about 45 % of the samples are in the kernel (page
  faults).

**What LLVM does with the M3 port (2026-11-28, Codon fork 9309bed, CLI release build, IR dumped before the LLVM passes,
opt-22/llc-22 on it; files in /tmp/claude-2545/llvmwork, recreatable).**

| Input to LLVM | Functions | Instructions |
|---|---|---|
| Codon's IR before optimization | 6,051 | 252,883 |
| after removing unreferenced functions (globaldce) | 5,177 | 225,931 |
| after O1 | 354 | 270,122 |
| after O1 then O3 (NES: O1 at compile, O3 at JIT) | 244 | 298,252 |

- LLVM does not mainly delete code: the instruction count stays the same or grows. It inlines the many small functions
  (about 42 instructions each) and simplifies the copies. Opcode mix before optimization: load 24 %, call 20 %,
  alloca 15 %, store 14 %, br 11 %; Codon gives each variable a stack slot that SROA removes.
- Time of O1 (18.5 s in opt): InstCombine 22 %, inliner 20 %, SROA 9 %, SimplifyCFG 6 %, EarlyCSE 5 %. Dead
  functions are 11 % of the instructions; removing them first gives 15.7 s.
- NES's second pipeline: O3 on the O1 output takes 9.4 s, machine code (llc -O2) 8.5 s after O1 and 10.5 s after O1+O3.
  O3 alone on Codon's IR: 25.4 s, against 18.5 + 9.4 s for O1 then O3.

**Why Codon's IR has 6,051 functions (same IR as above).** 1,028 distinct functions, each compiled per combination of
argument types. Median size 12 instructions; 1,914 functions have at most 5.
- Tiny generated helpers, one per type: `Tuple.__new__` 468 versions (4 instructions each), `Partial.__new__` 138,
  `type._force_cast` 99, `Import.__new__` 98, `gc.sizeof` 89, `gc.register_finalizer` 78. Inlining all functions of
  at most 5 instructions before O1 (always-inline, globaldce): O1 16.2 s -> 14.7 s.
- The NumPy loop engine: `ndarray._loop` 150 versions (334 instructions each, 50,060 in total), `_loop_nd` 177 (27,651),
  `_loop_call` 110: 31 % of all instructions. The 150 `_loop` versions differ mainly by the functor (102 distinct: the
  operation, its dtypes, scalar on the left/right, or a function) and the operand tuple (35 distinct); the other
  parameters ('all'/'none', out, dtype tuple) add few. Each distinct NumPy operation of the UDF gets its own loop driver,
  not only its own inner loop.

**Rejected: splitting the operation-independent part out of `ndarray._loop` (2026-11-28).** `_loop_plan` (contiguity,
broadcasting, loop order, allocation) and the result construction as module-level functions of shapes, strides and
dtypes; only the element loops stayed per operation. CLI build of the M3 port (measure.sh, output identical to the
reference in all runs):

| Variant | Build (s), 2 runs | Instructions before LLVM |
|---|---|---|
| fork 9309bed | 80.2, 79.9 | 252,883 |
| split | 80.1 | 239,898 (41 `_loop_plan` versions) |
| split, helpers `@noinline` | 76.9, 79.7 | - |

No gain beyond noise: the bulk of `_loop`/`_loop_nd` is the element loops (contiguous, scalar operand and strided
variants for vectorization), which must stay specialized per operation. The patch is kept in
/data-ssd/lukas/codon-tests/rejected-loop-plan-split.diff.

**Codon compile cache (2026-11-28, NES on Codon fork 9309bed, relwithdebinfo).** `CodonCompileCache` keeps compiled
Codon UDFs on disk; see the design document (Compile cache) for the key and the invalidation. Chart:
/data-ssd/lukas/kaggle-nfl/m3/plots/compile_cache.png.

| Run | Codon compile | JIT | Whole run |
|---|---|---|---|
| M3 port in the runner (nes_measure.sh, 3 rounds), empty cache | 48.3 s | 16.5 s | 134 s |
| same, cache hit (entry 21 MB) | 0.17 s | 15.9 s | 76 s |

Output identical apart from the timing text (same LSA counts). UDF systests (nes-systests/udf, 410 queries, the same 6
known failures as E150 in every run): interpreter mode with an empty cache 163 s (90 compiles, 5 hits for UDFs that
several tests define alike), again 57 s (95 hits, no compile), compiler mode 88 s (95 hits); cache 93 MB. New tests
in UdfCatalogTest: an unchanged UDF is loaded, a changed module and a module that appears earlier in the import paths
compile again, NES_UDF_CACHE=0 writes no entry. The JIT (16 s for the port) is not cached.

## M4: the whole pipeline (single model) as one NES query (2026-11-28)

**K_mat trained on the training plays.** The `params.json` of each weight folder (`weights/model/weights/*/`) gives the
training set size (`num_data`: training, validation):

| Model | num_data | save_dir |
|---|---|---|
| det_v2s (stage 2 of the single model), det_v2m, det_v2l, det_v2xl | 52,141 / 2,614 | `exp_004_run_25_2*_bicubic_all/` |
| det_base (stage 1) | 36,216 / 2,614 | `exp_004_run_09/` |
| map, team | 18,314 / 0 | `..._ALL_pseudo/`, `..._pseudo_r1_all/` |

The 120 training videos have 52,142 labelled frames (`train_labels.csv`), so the stage-2 detectors saw every labelled
frame of the training videos (the "_all" runs). The map and team models have no validation set. Scores on the 60
training plays are therefore training scores, not test scores. The comparison of NES with the notebook stays valid (the
same models in both), but neither score estimates the leaderboard score. The 3 test plays have no labels.

**The query.** `gen_m4_test.py` writes one systest per video (`queries/generated/M4Pipeline_<GAME_PLAY>_<VIEW>.test`,
not committed), UDFs `udfs/kaggle_m4.py`, `m4_submission.py` turns the result file into a submission. One query from the
video file and the tracking file to the submission rows:

- per frame: det1, the stage-1 UDFs, `resize_bicubic`, det2, `helmets7` (the helmets with the 7 columns of the notebook),
  the mapper (as M2);
- the tracking of each frame: M1's segments (`ASOF JOIN TABLE`), the raw x and y of the segment start, packed per frame by
  the aggregate UDF `pack_tracking` (sorted by player name, as the notebook's table), joined to the frames with
  `JOIN TABLE` on the frame number;
- steps 3-5: the aggregate UDF `assign_video`, one window per video, runs the M3 port in frame order; the table UDF
  `explode_submission` makes one row per submission row.

Commands (build: relwithdebinfo preset, Codon fork 9309bed, commit: the commit that adds this text):

```
python3 gen_m4_test.py /data-ssd/lukas/kaggle-nfl 57583_000082 Endzone
NES_UDF_PATH=$PWD/udfs systest -t queries/generated/M4Pipeline_57583_000082_Endzone.test --query-timeout 3600 \
    --clusterConfig nes-systests/configs/topologies/single-node.yaml --workingDir /data-ssd/lukas/kaggle-nfl/m4/systest/<name> -- \
    --worker.python_udf.venv=<build>/nes-systests/systest/udf-process-venv --worker.default_query_execution.execution_mode=INTERPRETER \
    --worker.total_memory_in_bytes=34359738368 --worker.query_engine.number_of_worker_threads=32
python3 m4_submission.py <workingDir>/<...>.csv 57583_000082 Endzone OUT.csv
uv run score_submission.py /data-ssd/lukas/kaggle-nfl/scorer/nfl-helmet-assignment-getting-started-guide.ipynb /data-ssd/lukas/kaggle-nfl/competition/train_labels.csv OUT.csv
```

Findings while getting there:

- **The memory budget.** The Video source reads ahead of the models; each frame is an unpooled buffer of 2.7 MB. With the
  default `total_memory_in_bytes` (256 MB, half of it for unpooled buffers) the query fails after about 46 frames ("no
  buffer of 2764800 bytes for a frame"). 32 GB is enough for a whole video.
- **Worker threads.** NES builds OpenVINO with `THREADING=SEQ` (7904e4eef4): an inference runs on the worker thread that
  issues it, and the parallelism comes from several worker threads that take different frames (the Video source writes
  one frame per buffer). systest's default topology has two nodes with one worker thread each, so all frames ran on one
  thread: det1 3.7 s, det2 about 5 s per frame. In OpenVINO 2025.3 alone (`bench_models_ov.py`, NES's compile settings,
  which give 8 threads) det1 takes 0.55 s and det2 1.55 s at 1152×2048. With 16 worker threads, det1 over 16 frames takes
  5.6 s instead of 59.7 s.
- The helmet size of stage 1 is still the mean of the current frame (M2), not the notebook's running mean
  (`HelmetSizeHist`).

**Result on 57583_000082 Endzone** (NES: 32 worker threads, two-node topology for this run):

| Submission | rows | score (impacts ×1000) | unweighted |
|---|---|---|---|
| NES, whole pipeline | 8998 | 0.9874 | 0.9593 |
| K_mat's notebook, LCG random numbers (M3) | 8990 | 0.9874 | 0.9595 |
| K_mat's notebook, TensorFlow's random numbers | 8983 | 0.9897 | 0.9667 |

- Against K_mat with the same random numbers: 7748 rows equal, 8138 boxes equal; 276 of 472 frames have the same boxes.
  The other frames differ in the boxes, which the stage-2 zoom decides; it comes from the helmet size (current frame in
  NES, running mean in the notebook). The score is the same.
- Time: query 196 s (Endzone; Sideline 285 s on the single-node topology), about 470 s per video with systest's start
  (registration from the compile cache, model conversion: about 70 s) and its end (about 140 s after the query, not
  examined). TensorFlow on the CPU takes 1115 s for the notebook on this video.

### M4: where the time of one video goes (2026-11-28)

A sampler (per-thread CPU time from `/proc` every 10 s, a gdb backtrace every 60 s) on the Endzone video, single-node
topology, 32 worker threads, build of commit 88685aeb20. Wall time 450 s:

| Time | Busy | What runs |
|---|---|---|
| 0-30 s | the `ovc` processes | conversion of the 3 models |
| 30-80 s | the systest main thread | serialization of the query plan; it holds the models as base64 text (240 MB) |
| 80-187 s | 1 worker thread | the setup of the inference operators: 3 models × 32 worker threads = 96 OpenVINO compiles, one after another |
| 187-360 s | 32 worker threads | the models (about 41 cores in use) |
| 360-410 s | 2 worker threads | steps 3-5 (the aggregate UDF) |
| 410-450 s | the systest main thread | after the query, not examined |

So 100 s of the 225 s query time is the model compile. `InferModelPhysicalOperator::setup` compiles one model per worker
thread in a loop, on one thread, and `OpenVinoRuntime::compile` holds a process-wide lock during the compile.

**Parallel compiles crash.** With the compiles in parallel (one thread each, the lock only around the model cache), the
query crashed with heap corruption (`malloc(): unaligned tcache chunk detected`). A clone of the model per compile did
not help. `repro/ov_concurrent_compile/` reproduces it without NES: it reads a model as NES does and compiles it from N
threads with NES's compile hints. With the IR of det2 or the mapper and 16 threads, most runs crash in about 3 s; with 4
threads, about 1 run in 4. det1 did not crash.

```
ovc /data-ssd/lukas/kaggle-nfl/m2/onnx/det2.onnx --output_model ir/det2.xml
cmake -S repro/ov_concurrent_compile -B BUILD -G Ninja -DCMAKE_CXX_COMPILER=clang++-22 -DCMAKE_BUILD_TYPE=RelWithDebInfo \
      -DCMAKE_PREFIX_PATH=<nes-build>/vcpkg_installed/x64-linux-none-local
BUILD/ov_concurrent_compile clone 4 ir/det2.xml
```

**Cause (Undo recording, `live-record --retry-for 15min --save-on error --thread-fuzzing`, failed on attempt 17).** The
crash is `free(): invalid next size` in the destructor of a pattern node. Backward from it, with a watchpoint on the
chunk header: the chunk was already free, another compile thread had received it from `malloc`, and before that a
third thread had freed it as a node of a `std::map<std::string, ov::Any>`. That map is the member of
`collect_node_attrs(...)::visitor`, a function-local `static NodeComparingVisitor` in OpenVINO's `SharedOpOptimization`
pass (`shared_ops_optimization.cpp`). Every compile in the process uses this one visitor, and `visit_attributes`
clears and fills its member map, so concurrent compiles free the same map nodes twice. The bug is in OpenVINO 2025.3.0
(the version of the NES port). Upstream fixed it in b69e1c0a13 ("Fix sharedOpsOptimization pass for multi-threading
issue", 2025-10-21: the visitor is a local variable).

**The fix (commit 5cf5cb61b3).** The OpenVINO port backports the upstream fix (`shared-ops-optimization-thread-safe.patch`),
and the inference operator compiles its per-thread models in parallel (the lock covers only the cache of read models).
After the rebuild, the repro did not crash: 0 of 10 runs with 16 threads on det2 and the mapper (shared model and
clone), 0 of 5 runs with 32 threads on all 3 models. Before, the same command crashed in nearly every run.

Endzone video, same command as above, warm Codon cache: wall time 450 s -> 361 s, result file identical to the run with
serial compiles. The compile phase is about 25 s instead of about 107 s. systest's query time stays at about 225 s, so
it does not measure from the start of the operator setup. Phase bounds from the sampler (10 s resolution):
`results/m4_phases.png` (`uv run plot_m4_phases.py results/m4_phases.png`).

The rest of the fixed cost per video: model conversion by `ovc` (about 30 s), the serialization of the query plan with
the base64 models (about 50 s), steps 3-5 on one thread (about 40 s), and about 50 s on the systest main thread after
the query (not examined).

## M4 on 10 training plays (2026-11-28)

The first 10 plays of the training set (20 videos): 57583_000082, 57584_000336, 57584_002674, 57586_000540,
57586_001934, 57586_004152, 57594_000923, 57596_002686, 57597_000658, 57597_001242. Build and query as in the M4
sections above (commit eff4d408e4 for the first batch, e38ed3cc15 for the reruns).

```
run_m4_videos.sh <build> /data-ssd/lukas/kaggle-nfl /data-ssd/lukas/kaggle-nfl/m4/plays10 <GAME_PLAY>_<VIEW>...
M4_MEMORY_BYTES=103079215104 run_m4_videos.sh ...   # the 3 reruns
uv run kmat_reference_batch.py /data-ssd/lukas/kaggle-nfl/m4/kmat <GAME_PLAY>_<VIEW>...   # 8 processes, 16 TF threads each
uv run score_videos.py <scorer notebook> train_labels.csv results/m4_plays10_scores.csv \
    "NES=/data-ssd/lukas/kaggle-nfl/m4/plays10/nes_*.csv" "K_mat=/data-ssd/lukas/kaggle-nfl/m4/kmat/kmat_single_*.csv"
uv run plot_m4_scores.py results/m4_plays10_scores.csv results/m4_plays10_scores.png [unweighted]
```

`run_m4_videos.sh` runs two videos at the same time, each on one CPU socket (`taskset`, 32 cores, 64 hardware threads),
with 32 worker threads and its own ports.

**Score.** The same as K_mat's notebook (TensorFlow's random numbers) over the 20 videos:

| Submission | rows | score (impacts ×1000) | unweighted |
|---|---|---|---|
| NES, one query per video | 173,875 | 0.9450 | 0.9439 |
| K_mat's notebook | 174,115 | 0.9464 | 0.9418 |

Per video: `results/m4_plays10_scores.png` (weighted) and `results/m4_plays10_scores_unweighted.png`, the numbers in
`results/m4_plays10_scores.csv`. The weighted score of one video moves by up to ±0.05 between NES and the notebook,
because a video has few impact boxes and each has weight 1000. The unweighted score per video differs by at most 0.02,
and neither side is better on most videos. The cause of the differences is the stage-2 zoom (helmet size of the current
frame in NES, running mean in the notebook) and the random numbers of the registration (see the M4 Endzone result).

**Time (NES).** 17 videos ran without a failure in the first batch: mean wall time 331 s per video (Endzone 244-414 s,
Sideline 325-426 s), two videos at the same time, so about 165 s of machine time per video. The 3 reruns ran while K_mat's
notebook used the other cores (471 s, 847 s, 1148 s) and are not comparable. K_mat's notebook ran 8 processes at the
same time on 16 hardware threads each, together with the NES reruns: 994-4922 s per video, not comparable either. On the
whole machine alone it takes 1115 s for 57583_000082 Endzone.

**Memory.** 3 Sideline videos failed with 32 GB (`--worker.total_memory_in_bytes`): "Cannot allocate unpooled buffer"
(4.5 MB, 13 MB, 30 MB buffers). With 96 GB, two of them passed. The third (57594_000923 Sideline) was killed by the
kernel's OOM killer while the other rerun and K_mat's notebook were running; alone it passed. The process RSS of that run
(sampled every 2 s) grew to 231 GB during the query, 2.4 times the budget of 96 GB, then fell to 54 GB before the end.
Most of the memory is therefore outside the buffer manager's budget (not examined: the variable-sized data of the
UDF and model outputs is a candidate). Sideline videos need more memory than Endzone videos; the stage-2 zoom of the
small Sideline helmets gives larger det2 inputs.

Two problems of the batch script, fixed during the run: systest exits with 16 also when the query fails (not only when
the result differs from the placeholder), so the script now checks the log for "the query failed"; and a failed query
wrote an empty submission, which the rerun skipped.

### M4: where the memory peak comes from (2026-11-29)

Video 57594_000923 Sideline, budget 96 GB (`M4_MEMORY_BYTES=103079215104`), one CPU socket, alone on the machine.
Commands (commit: the commit that adds this text):

```
M4_CPUS=64-127 M4_MEMORY_BYTES=103079215104 mem_probe.sh <build> /data-ssd/lukas/kaggle-nfl OUT 57594_000923_Sideline 60 120 180 220
M4_THREADS=8 M4_CPUS=64-127 M4_MEMORY_BYTES=103079215104 mem_probe.sh <build> /data-ssd/lukas/kaggle-nfl OUT 57594_000923_Sideline 1000
M4_CPUS=64-127 M4_MEMORY_BYTES=103079215104 mmap_sites.sh <build> /data-ssd/lukas/kaggle-nfl OUT 57594_000923_Sideline 80 300
uv run det2_memory.py ir/det2.xml 704x1280 960x1664 1216x2048 1216x2048 1472x2560 704x1280
uv run plot_m4_memory.py results/m4_memory_threads.png 96 "32 worker threads=<probe 32>/rss.txt" "8 worker threads=<probe 8>/rss.txt"
```

**Most of the memory is per worker thread: the OpenVINO models.** `results/m4_memory_threads.png`:

| Worker threads | Peak RSS | Wall time |
|---|---|---|
| 32 | 230 GiB | 819 s |
| 8 | 121 GiB | 1990 s |

Both runs give the same result file. 24 worker threads more cost 109 GiB, about 4.5 GiB per worker thread; about
86 GiB does not depend on the thread count. Of that, the pool of pooled buffers is one 49.7 GiB mapping (the budget's
pooled half, touched in full); the unpooled half of the budget is at most 48 GiB.

- At 220 GiB RSS (`malloc_info`), glibc's arenas hold 29.5 GB (4.7 GB of it free), and 791 live allocations that malloc
  served by `mmap` hold 212 GiB. The peak is memory in use, not fragmentation.
- All 300 `mmap` calls of at least 1 MiB after RSS passed 80 GiB come from OpenVINO,
  `ov::intel_cpu::MemoryBlockWithReuse::resize` (blocks of 17-66 MiB, from all 32 worker threads, in
  `Node::updateShapes` and `Graph::Infer`). With dynamic input shapes, each node output has its own memory block, which
  grows to the largest shape seen and does not shrink. det2's input size changes with the stage-2 zoom
  (`stage2_hw`: 25 / mean helmet size, ×720 and ×1280, in steps of 64); the small Sideline helmets give large sizes,
  up to 1216×2048 and more.
- One compiled det2 alone (OpenVINO 2025.3.0, NES's compile hints): 0.26 GiB after compile, 1.6 GiB after a
  1216×2048 inference, 2.2 GiB after 1472×2560, and it stays there for smaller inputs. Over 40 random stage-2 sizes
  (rate 1.2-1.75) it levels off at 1.8 GiB. det1 holds 0.5 GiB and the mapper 0.36 GiB after inference. Every worker
  thread compiles its own copy of the three models, so 32 threads hold about 80-85 GiB in models; the rest of the
  4.5 GiB per thread is not attributed (glibc's per-thread arenas hold 29.5 GB in total).
- With 8 threads, RSS grows during the whole query: a det2 copy grows each time one of its frames has a larger stage-2
  size than before.

**The OOM kills.** Three runs were killed by the kernel (signal 9) while the machine had more than 500 GB free. NUMA node 0
was full: /dev/shm holds 83 GB on node 0 (`/dev/shm/nes-udf-perf-eval`, 76 GB of earlier benchmark data), there is no
swap, and the pooled buffers of a run on CPUs 0-63 are first touched on node 0. In LATENCY mode, OpenVINO's CPU plugin
binds the weights and scratch pads of a model to the NUMA node of its stream (`mbind(MPOL_BIND, MPOL_MF_MOVE |
MPOL_MF_STRICT)` in `cpu_memory.cpp`, used only when `hintPerfMode == LATENCY`, `graph.cpp` `GetNumaNodeId`). The
`numa_maps` of a run on CPUs 0-63 show 71 `bind:0` mappings from the first inference (t = 91 s), when node 0 had 0 GB
free; the process was killed seconds later at 55 GiB RSS. On CPUs 64-127 the same run passed (node 0 untouched).

### M4: model operators on inference threads of their own (2026-11-29)

New option `optimizer.inference_threads=K` (commits c399de7a31, 2cfc4ebaf1). With K > 0, the decomposer cuts the plan
at each model operator into an `Inference` sink and source, as for out-of-process UDFs, but in the same process. The
sink hands each row buffer (with empty slots for the model's outputs) to the source through an in-process channel,
without a copy. The source compiles the model once for K streams (THROUGHPUT) and runs K threads with one infer request
each; it writes the outputs into the same buffer and passes it on with its metadata. The source gets the model by its
path through a process-wide import cache, so the ONNX file is converted once. Each source holds at most K buffers in
its channel and K in flight. The first version used the limits of UDF process sources (256 in flight) and ran out of
the 96 GB buffer budget on this video. Only row layouts are cut; there is no batching (one inference per row, as
before).

All inference systests pass with `--optimizer.inference_threads=4` (a breakpoint confirmed that the inference sources
run). Video 57594_000923 Sideline, CPUs 64-127, budget 96 GB, 32 worker threads, build at 2cfc4ebaf1:

```
M4_CPUS=64-127 M4_MEMORY_BYTES=103079215104 mem_probe.sh <build> /data-ssd/lukas/kaggle-nfl OUT 57594_000923_Sideline 60 120 180
M4_CPUS=64-127 M4_MEMORY_BYTES=103079215104 M4_EXTRA="--optimizer.inference_threads=32" mem_probe.sh ...   # same arguments
M4_CPUS=64-127 M4_MEMORY_BYTES=103079215104 M4_EXTRA="--optimizer.inference_threads=16" mem_probe.sh ... 60 120
uv run plot_m4_memory.py results/m4_memory_inference_threads.png 96 "Model on 32 worker threads=..." ...
```

`results/m4_memory_inference_threads.png`:

| Model runs on | Peak RSS | Wall time | Time from 20 GiB RSS to the end |
|---|---|---|---|
| 32 worker threads (operator) | 226 GiB | 862 s | 814 s |
| 32 inference threads | 233 GiB | 826 s | 696 s |
| 16 inference threads | 155 GiB | 963 s | 912 s |

All three submissions are byte-identical to the one of the 10-play run. The run with 32 inference threads started with a
cold Codon compile cache (the binary had changed), which cost about 80 s before the query started; the last column
leaves that out.

- With as many concurrent inferences as before, memory does not go down: one compiled model with 32 streams holds about
  as much as 32 compiled models. The time goes down by about 15 %.
- With 16 inference threads, the peak goes down by 71 GiB (31 %) and the time goes up by 12 %. The option sets the number
  of concurrent inferences apart from the worker threads, and that number decides the memory.

**det2 alone: 32 compiled models against one model with 32 streams** (commit 7314fae947; Python package openvino
2025.3.0, one inference thread per stream, 32 threads that each infer 704×1280, 960×1664, 1216×2048, 1088×1920 and
1472×2560 once):

```
taskset -c 64-127 uv run det2_streams.py ir/det2.xml separate 32 704x1280 960x1664 1216x2048 1088x1920 1472x2560
taskset -c 64-127 uv run det2_streams.py ir/det2.xml shared 32 704x1280 960x1664 1216x2048 1088x1920 1472x2560
uv run plot_det2_streams.py results/det2_streams_k32.txt results/det2_streams_k32.png
```

`results/det2_streams_k32.png`: the compile takes 45 s for 32 models and 2 s for one model with 32 streams (RSS 3.7 against
1.0 GiB after the compile). After the inferences, RSS is 66.6 against 61.3 GiB. The intermediate buffers of the
concurrent inferences (about 1.9 GiB each at these sizes) are most of the memory; sharing the model saves only the
weights. The time of the inferences is not comparable: in the Python package, the 32 LATENCY models ran all their
threads on 8 CPUs (64-78, one NUMA node), which NES's worker threads (THREADING=SEQ, inference on the calling thread)
do not.

Open: a fixed (padded) det2 input size, so that OpenVINO can plan and reuse the intermediate buffers; batching (for a
GPU later).

### M4: det2 compiled for one fixed input size (2026-11-29)

det2 reshapes its flat image input with the values of its second input `hw`, so a fixed image shape alone keeps the
model dynamic. `det2_static.py` (commit d26429354e) replaces `hw` by a constant and fixes the image shape; then every
output shape is static. It compiles with NES's hints and one inference thread, in one process per variant and size
(Python package openvino 2025.3.0):

```
taskset -c <cpu> uv run det2_static.py ir/det2.xml dynamic|static 704x1280|1216x2048|1472x2560 3
taskset -c 64-79 uv run det2_static.py ir/det2.xml static 384x640 1 --compare
uv run plot_det2_static.py results/det2_static.txt results/det2_static.png
```

`results/det2_static.png`: compiled for the one size, det2 holds 0.54 / 0.93 / 1.21 GiB after the inferences, against
0.85 / 1.60 / 2.19 GiB with dynamic shapes (about 40 % less; without the 0.3-0.4 GiB after the compile, the memory of the
inference itself goes down by more than half). The time per inference is the same (1216×2048: 10.5 against 10.6 s;
1472×2560: 15.7 against 16.4 s). The outputs of both variants differ by at most 4e-5 (float rounding).

This holds for one size per compiled model. A dynamic det2 grows to the largest size it has seen, so the comparison for
a video is: one static model per size class (each with its own buffers, and each stream holds one per class) or one
static model at the largest size (padding costs compute: 704×1280 padded to 1472×2560 is 4.2 times the pixels) against
one dynamic model at its largest size. Which one wins depends on the distribution of the stage-2 sizes in a video, which
is not measured yet.

### M4: stage-2 sizes of the videos, and what fixed det2 sizes would cost (2026-11-29)

`stage2_sizes.sh` (commit 54663d44f3) runs det1 and `stage2_hw_code` (h · 100000 + w, as `stage2_hw` computes it) on
every frame of the 20 videos of the 10 training plays; about 100 s per video, two at a time (CPUs 16-63 and 64-127).
The sizes are in `results/stage2_sizes/<video>.csv`. det2 at the largest size that occurs, 2240×3968 (8.9 megapixels),
holds 4.62 GiB with dynamic shapes and 2.39 GiB compiled for that size (38.9 and 37.9 s per inference).

```
stage2_sizes.sh <build> /data-ssd/lukas/kaggle-nfl OUT $(cat /data-ssd/lukas/kaggle-nfl/m4/plays10.txt)
taskset -c <cpu> uv run det2_static.py ir/det2.xml dynamic|static 2240x3968 2
uv run stage2_options.py results/det2_static.txt results/stage2_sizes results/stage2_options 1.25
```

**The sizes spread widely within a video** (`results/stage2_options_distribution.png`): from 0.16 to 8.9 megapixels;
in a video, the largest frame has 1.5 to 3.1 times the pixels of the mean frame. Sideline videos are larger
(mean 0.95-4.56 megapixels) than Endzone videos (0.48-1.57).

**Options** (`results/stage2_options_options.png`, `results/stage2_options.csv`). The memory of one det2 fits
a + b · megapixels at all four measured sizes: dynamic 0.42 + 0.47 GiB, static 0.34 + 0.23 GiB per megapixel. The det2
compute is taken as proportional to the (padded) pixels. Mean over the 20 videos, per concurrent det2 inference:

| Option | Memory (estimated) | det2 compute |
|---|---|---|
| Dynamic shapes (as now): grows to the video's largest size | 1.80 GiB | 1.00 |
| One static size, the video's largest | 1.02 GiB | 2.04 |
| Size classes (×1.25 in height), every stream holds every class | 3.85 GiB | 1.25 |
| Size classes (×1.5), every stream holds every class | 2.71 GiB | 1.48 |
| Size classes (×1.25), one stream pool per class, streams by share of the pixels | 0.91 GiB | 1.25 |

- One size per video halves the memory but doubles the det2 compute (up to 3.1 times on one video). Size classes in
  every stream need more memory than dynamic shapes, as each class keeps its own buffers.
- With one pool per class (one inference source per class; a frame goes to the pool of its class), a stream holds one
  class only. That halves the memory for 25 % more det2 compute. This is an estimate: it assumes the streams split
  exactly by the pixels of each class, and it counts the 0.34 GiB after the compile per stream (the weights are shared
  within a pool, so this is on the high side). It also needs the class of a frame before det2, which `stage2_hw` gives.
- Padding changes the outputs near the right and bottom edges; not checked against the notebook yet.

### M4: prototype GPU backend (2026-11-29)

The VM now has an NVIDIA A100 (PCIe, 40 GB; driver 595.91.07, CUDA 13.2). Only the driver is installed: no CUDA toolkit,
cuDNN or TensorRT. OpenVINO's GPU plugin supports Intel GPUs only, so the GPU backend uses ONNX Runtime 1.22.0 with its
CUDA execution provider (commits 3c885da1c5, 4b0b7355cd, 5135f6d3aa):

- `optimizer.inference_device=GPU` (with `optimizer.inference_threads=K`): an inference source loads the model's ONNX
  file into one ONNX Runtime session on GPU 0, which its K threads run concurrently. For a model registered from another
  format (the mapper, a TensorFlow SavedModel directory), it takes `<model>.onnx` next to it; without one, the model stays
  on the CPU. Inputs and outputs are matched to the ONNX tensors by name.
- ONNX Runtime is not part of the build: NES loads `libonnxruntime.so` with `dlopen` (`NES_ONNXRUNTIME_LIBRARY`); only the
  API headers (from the official NuGet package, MIT) are in `nes-inference/runtime/thirdparty/onnxruntime`. The library and
  the CUDA 12 / cuDNN 9 libraries come from the pip packages: `eval "$(uv run ort_gpu_env.py)"` sets the environment.
  GitHub downloads are blocked on this VM; PyPI and NuGet work.
- cuDNN uses its heuristic algorithm choice (the default benchmarks again for each new det2 input size). The memory pool
  grows by the requested size and returns unused memory after each inference: with the defaults, 16 concurrent det2
  inferences ran out of the 40 GB.

All inference systests pass on the GPU (`--optimizer.inference_threads=4 --optimizer.inference_device=GPU`; a breakpoint
and `nvidia-smi` confirmed the session on the GPU). det2 alone on the GPU (Python, same ONNX Runtime): 24 / 53 / 144 ms per
inference at 704×1280 / 1216×2048 / 2240×3968, against 4.0 / 10.6 / 38.9 s on one CPU thread (OpenVINO).

M4 on video 57594_000923 Sideline, CPUs 64-127, 32 worker threads, 4 inference threads, budget 256 GB:

```
eval "$(uv run ort_gpu_env.py)"
M4_ONNX_DIR=/data-ssd/lukas/kaggle-nfl/m2/onnx-mapper-cpu M4_CPUS=64-127 M4_MEMORY_BYTES=274877906944 \
  M4_EXTRA="--optimizer.inference_threads=4 --optimizer.inference_device=GPU" mem_probe.sh <build> /data-ssd/lukas/kaggle-nfl OUT 57594_000923_Sideline 1000
uv run score_videos.py <scorer notebook> train_labels.csv results/m4_gpu_scores.csv "NES CPU=..." "NES GPU=..." "K_mat=..."
uv run plot_m4_gpu.py results/m4_gpu.png "Models on 32 worker threads (CPU)=862,226" ...
```

(`onnx-mapper-cpu` holds links to det1.onnx, det2.onnx and the mapper directory, but no mapper.onnx.)

`results/m4_gpu.png`: with det1 and det2 on the GPU and the mapper on 4 CPU streams, the query takes 608 s (862 s with
the models on 32 worker threads) at 180 GiB peak RSS; the GPU holds at most 14 GB and is busy 12 % of the time on average.
The submission scores the same: weighted 0.9828 (CPU 0.9831, K_mat 0.9837), unweighted 0.9539 (0.9548, 0.9564). It is not
byte-identical to the CPU one (another runtime and another device).

Open:
- **The mapper on the GPU fails.** With mapper.onnx on the GPU as well, two runs failed after about 260 s: once with
  `CUDNN_BACKEND_API_FAILED` in a det2 convolution, once with CUDA error 700 (illegal memory access; the cuDNN log shows a
  failed kernel launch). A CUDA error belongs to the whole context, so the reporting model need not be the cause. Not
  reproduced in Python: det2 alone, and det1 and det2 together, on all 509 frames of the video with 4 threads each, and
  the mapper with 1-22 boxes. With 0 boxes the mapper fails with a clean error (the M4 query does not pass 0 boxes).
- **The GPU is mostly idle.** The mapper on 4 CPU streams and the UDFs on the CPU now take the time; `inference_threads`
  applies to every model operator, so the mapper gets as few streams as the GPU models.
- With the 96 GB budget, the GPU run failed for lack of unpooled buffers (frames pile up in front of the mapper).

### M4: cost of the mapper (2026-11-29)

`mapper_cost.py`: one inference, best of 5, on the CPU (OpenVINO 2025.3, NES's hints, one inference thread) and on the GPU
(ONNX Runtime 1.22.0, CUDA, A100), with N boxes of 30 px:

```
taskset -c 64-79 uv run mapper_cost.py /data-ssd/lukas/kaggle-nfl/m2/onnx 5 5 22 40
```

| Model | CPU, 1 thread | GPU |
|---|---|---|
| det1 | 3604 ms | 22 ms |
| mapper, 5 helmets | 1499 ms | 26 ms |
| mapper, 22 helmets | 2059 ms | 40 ms |
| mapper, 40 helmets | 2678 ms | 48 ms |

On the CPU, the mapper costs about 2 s per frame with a full field of helmets, a bit more than half of det1. det2 grows with
the zoom (about 4.3 s per megapixel on one thread): about 2.6 s per frame on an average Endzone frame and about 20 s on the
average frame of 57594_000923 Sideline. So the mapper is about a quarter of the CPU model time on Endzone videos and less
than a tenth on that Sideline video. In the GPU run, it ran on 4 CPU streams: 509 frames × about 2 s / 4 ≈ 250 s, which
alone explains a large part of the 608 s.

### M4: device and threads per model, and the mapper crash on the GPU (2026-11-29)

**Settings per model** (commit f8bd29e48c): `CREATE MODEL ... SET ('CPU' | 'GPU' AS DEVICE, n AS THREADS)`. A model with
THREADS > 0 gets its own Inference sink and source with that many threads on its device; other models stay in their
pipeline. The settings are part of the registered model and travel with the plan; `optimizer.inference_threads` and
`optimizer.inference_device` remain the default for models without settings. Invalid options fail with an error (DEVICE
not CPU or GPU, GPU without THREADS, unknown option). Systest `inference/InferModelOwnThreads.test`: one of two nested
models on 2 threads of its own. `gen_m4_test.py` takes the options per model from M4_SET_DET1, M4_SET_DET2, M4_SET_MAPPER.

**The mapper crash.** Several threads on one ONNX Runtime session crash the mapper: CUDA error 700 (illegal memory
access) in the `Loop` node that tf2onnx makes of `CropAndResize`, then an abort. Reproduced in Python with ONNX Runtime
1.22.0 alone (`mapper_race.py`, scratch): 4 threads crash within seconds, with or without the shrinking of the memory pool;
1 thread runs 1200 inferences without errors; 4 threads with one session each run 300 inferences each without errors.
Boxes at or outside the frame edge, huge, NaN, infinite, flipped or empty do not cause it. With `CUDA_LAUNCH_BLOCKING=1`
the M4 run passed, as every kernel ends before the next starts. det1 and det2 have no control-flow nodes, which is why
they never crashed. Fix (commit 2a6cbdb23a): each GPU runtime creates an ONNX Runtime session of its own (a copy of the
weights per thread on the GPU; each thread also gets its own CUDA stream).

**M4 on 57594_000923 Sideline** (CPUs 64-127, 32 worker threads, budget 256 GB):

```
M4_SET_DET1="'GPU' AS DEVICE, 4 AS THREADS" M4_SET_DET2="'GPU' AS DEVICE, 4 AS THREADS" M4_SET_MAPPER="16 AS THREADS" \
  M4_CPUS=64-127 M4_MEMORY_BYTES=274877906944 mem_probe.sh <build> /data-ssd/lukas/kaggle-nfl OUT 57594_000923_Sideline 1000
# all three on the GPU: M4_SET_MAPPER="'GPU' AS DEVICE, 4 AS THREADS"
uv run plot_m4_gpu.py results/m4_gpu.png "Models on 32 worker threads (CPU)=862,226" ...
```

| Models | Wall time | Peak RSS | GPU memory, mean use | Score (weighted / unweighted) |
|---|---|---|---|---|
| det1, det2 on the GPU (4 threads), mapper on 16 CPU threads | 547 s | 184 GiB | 14.5 GB, 14 % | 0.9828 / 0.9539 |
| all three on the GPU (4 threads each) | 535 s | 198 GiB | 18.2 GB, 13 % | 0.9828 / 0.9540 |

(`results/m4_gpu.png`; CPU: 862 s, 0.9831 / 0.9548; K_mat 0.9837 / 0.9564.) The mapper on more CPU threads or on the GPU
saves only 60-70 s: the GPU is busy 13-14 % of the time, so neither the models nor the mapper limit the query now. Next:
find what does (fixed costs per query, the CPU UDFs between the models, `assign_video`).

### M4: where the time goes, all models on the GPU (2026-11-29)

`profile_m4.sh` (commits 03f324ca8c, 57d6308259) starts systest under `perf record` (49 Hz, call stacks, child processes
included) and logs the process's CPU use per second. `perf_phases.py` and `perf_timeline.py` attribute the samples (the
latter to activities by thread name or a function on the stack, first rule that matches). Video 57594_000923 Sideline,
CPUs 64-127, 32 worker threads, all three models on the GPU (4 threads each), budget 256 GB, warm Codon cache: 403 s (a run
without perf: 376 s; the earlier 535 s included recompiling the UDFs after a rebuild).

```
M4_SET_DET1="'GPU' AS DEVICE, 4 AS THREADS" M4_SET_DET2=... M4_SET_MAPPER=... M4_CPUS=64-127 M4_MEMORY_BYTES=274877906944 \
  profile_m4.sh <build> /data-ssd/lukas/kaggle-nfl OUT 57594_000923_Sideline
perf script -i OUT/perf.data -F comm,tid,time,ip,sym,dso | python3 perf_timeline.py OUT/timeline.csv 5
uv run plot_perf_timeline.py OUT/timeline.csv results/m4_gpu_profile_timeline.png "..."
```

`results/m4_gpu_profile_timeline.png`:

| Time | Activity | CPU |
|---|---|---|
| 0-35 s | `ovc` converts the three models (ONNX, TensorFlow) to OpenVINO IR, child processes | about 10 cores |
| 30-145 s | `BufferManager::create`, single-threaded | 1 core, about 110 s |
| 140-275 s | processing: ONNX Runtime CUDA (CPU side) 438 CPU s, interpreted record access (hash map of the fields per record, INTERPRETER mode) 317 CPU s, Codon UDF code | about 7 cores |
| 275-305 s | end of the processing, `assign_video` (Codon) | 1 core |
| 305-400 s | `BufferManager::destroy` (NodeEngine destructor), single-threaded | 1 core, about 90 s |

- The processing of the 509 frames takes about 135 s; the GPU is mostly idle in it. Half of the run is setting up and
  tearing down the buffer pool: at 256 GB, its pooled half is 33.5 million buffers of 4 KB, each with a control block that
  is created and destroyed one by one. With 96 GB (12.6 million buffers) a stack sample at 123 s also showed
  `BufferManager::initialize`, so the cost grows with the budget; not measured at other sizes.
- The model conversion runs for every query, also for models that then run on the GPU from their ONNX file.
- ONNX Runtime's CUDA provider uses about 3 cores of CPU time during the processing. Not checked where in it (waiting for
  the GPU or copying are likely).
- The interpreted record access is a property of INTERPRETER mode, which these runs use; the compiled mode is not measured.

### M4: memory budget and startup (2026-11-29)

**Why 256 GB were needed.** The budget ran out in the unpooled half, not because of the data. `UnpooledChunksManager` gives
each thread its own current chunk of max(request, 10 × rolling average of the thread's last 100 requests), counts the
whole chunk against the budget, and frees it only with its last buffer. With the M4 images (55-107 MB per frame),
chunks of a thread grew to about 1 GB, and small buffers that live longer kept them. Fewer buffers in flight per source
(`worker.default_max_inflight_buffers=8`) did not help: the run at 64 GB still failed after 139 s at 70 GiB RSS.

Fix (commit 819d30783b): an unpooled buffer of at least 1 MiB gets a chunk of its own size, which is freed with it; it
does not enter the rolling average or replace the thread's shared chunk. Unit test `LargeBuffersReleaseTheirBudget`
(50 buffers of 20 MiB with a 64 MiB budget, each followed by a small buffer that is kept). All-GPU M4 at 64 GB: passes,
peak RSS 76 GiB (198 GiB at 256 GB), submission identical.

**Caches for startup.**
- Codon compile cache (commit eb6d56e75d): the key took size and modification time of the running executable, so every
  rebuild of NES recompiled all UDFs (about 75 s for M4). It now takes a build-time hash over the UDF compiler, the Codon
  plugins and SDK and the Codon library (`HashCodonCacheInputs.cmake`, rewritten only on change) and content hashes of
  the plugin libraries. Checked: hits after touching and rebuilding an unrelated file; a changed compiler source changes
  the identity.
- Model import cache (commit fb85704a0b): ovc's output is kept under ~/.cache/nes/openvino-import (NES_MODEL_IMPORT_CACHE),
  keyed by a SHA-256 over the model's content, the converter and its options. Inference systest with two models: 5.2 s
  on the first run, 1.0 s on the second.

**Result** (all three models on the GPU, 64 GB, warm caches, under perf): 234 s instead of 403 s, submission identical.
`results/m4_gpu_profile_timeline_cached.png`: ovc only for its version check (0-5 s), buffer pool setup about 27 s,
processing 35-195 s, teardown about 30 s.

```
M4_SET_...=... M4_CPUS=64-127 M4_MEMORY_BYTES=68719476736 run_m4_videos.sh ...   # fills the caches (318 s)
M4_SET_...=... M4_CPUS=64-127 M4_MEMORY_BYTES=68719476736 profile_m4.sh <build> /data-ssd/lukas/kaggle-nfl OUT 57594_000923_Sideline
```

### M4: compiled mode, and cuDNN planning as the bottleneck on the GPU (2026-11-29)

**All earlier M4 times in this file ran in interpreter mode** (`execution_mode=INTERPRETER` in run_m4_videos.sh).
From commit 7fe759db2e on, run_m4_videos.sh runs compiled by default (`M4_EXECUTION_MODE`); measurements use compiled mode.

All three models on the GPU (4 threads each), 64 GB, warm caches, under perf: compiled 225 s, interpreted 234 s. The
submissions contain the same rows (only their order differs; same score, weighted 0.9828). The interpreted record access
(about 2 cores) is gone, but the wall time hardly changes, so it was not on the critical path.

The processing phase (40-160 s, 7.4 cores on average) in compiled mode (`perf_phases.py processing=40-160`):
- About 25 % of the CPU samples are cuDNN choosing convolution algorithms (`EngineHeuristics`, `EngineConfig::finalize`)
  in the threads of the inference sources. cuDNN plans each convolution again for each new input size, per session.
  57594_000923 Sideline has 70 different det2 sizes (32 on average over the 20 videos), and each of the 4 sessions of a
  model plans each size itself. While a thread plans on the CPU, its GPU work waits: the GPU is busy 13 % of the time.
- About 10 % are copies of VARSIZED values (the images) when an emit writes them into its output buffer
  (`getRecordBufferStore`, `memmove`).

A first guess, that the in-flight limit of the inference sources (set to their thread count) throttled the pipelines
after them, was wrong: the limit counts buffers that no pipeline has taken yet, and with settings per model it was 0 (no
own limit, so the default of 64). Commit 2cefe306cc removes the override.

### M4: session pool keyed by input shape (2026-11-29)

ONNX Runtime keeps the plan of the last input shape per session only (det2, one session, heuristic search: same size
37-52 ms, size changed 230-260 ms; exhaustive search: about 1.6 s on a change). det2's size flickers between neighbouring
frames (1600×2816 and 1600×2880 on 57594_000923 Sideline: `stage2_hw` rounds down to steps of 64 at a boundary), so with 4
sessions taking frames in turn, 67 % of the frames planned (48 % on average over the 20 videos; routed by size: 20 % / 9 %).
An idle det2 session holds about 125 MiB on the GPU (32 sessions after one inference each: 4.4 GB with shrinking).

Commits 15ceb11822, 5c5817fdf7: a GPU model runs on a pool of sessions. A run takes an idle session that last ran the same
input shapes, else a new one up to a cap, else the least recently used idle one; one inference per session at a time.
`CREATE MODEL ... SET ('GPU' AS DEVICE, n AS THREADS, m AS SESSIONS)` sets the cap (default 32, or
NES_ONNXRUNTIME_MAX_SESSIONS); NES_ONNXRUNTIME_ARENA_SHRINK=0 turns off returning the GPU pool memory after each run.

M4, compiled, all models on the GPU with 4 threads, 64 GB, under perf:

| Sessions | Wall time | GPU memory | cuDNN planning in the processing phase |
|---|---|---|---|
| one per thread | 225 s | 16.8 GB | about 25 % of 886 CPU s |
| pool (32 per model), shrinking | 227 s | 22.3 GB | about 10 % of 805 CPU s |
| pool (16 for det2 and mapper), no shrinking | failed after 91 s: GPU out of memory while loading the mapper | 40.4 GB | - |

Same rows in the submission. The pool removes most of the planning, but the wall time stays: planning was not on the
critical path. Not found yet what is; about 25 % of the processing CPU time copies VARSIZED values in emits
(`getRecordBufferStore`, `memmove`).

### M4: where frames wait, traced per inference stage (2026-11-29)

Commit 2e885e0b6a: with NES_INFERENCE_TRACE_DIR set, each inference source writes per buffer when a thread started to wait
for it, got it, and ended its inference (including writing the outputs into the buffer), the buffers left in the
channel, when finished buffers were passed on, and how often the sink in front found the channel full.
`plot_inference_trace.py` summarizes and draws it.

```
NES_INFERENCE_TRACE_DIR=OUT/trace M4_SET_DET1="'GPU' AS DEVICE, 4 AS THREADS" M4_SET_DET2=... M4_SET_MAPPER=... \
  M4_CPUS=64-127 M4_MEMORY_BYTES=68719476736 run_m4_videos.sh <build> /data-ssd/lukas/kaggle-nfl OUT 57594_000923_Sideline
uv run plot_inference_trace.py OUT/trace results/m4_gpu_inference_trace.png "..."
```

All models on the GPU, 4 threads each, compiled, pool (32 sessions) with shrinking; 195 s.
`results/m4_gpu_inference_trace.png` (traces in `results/m4_gpu_inference_trace/`):

| Model | Threads busy inferring | Per inference | Throughput | Sink found the channel full |
|---|---|---|---|---|
| det1 | 92 % (0-27 s) | 194 ms | 509 frames in 27 s | 18,927 times |
| det2 | 100 % (3-96 s) | 733 ms | 509 frames in 93 s | 64,117 times |
| mapper | 100 % (16-106 s) | 705 ms | 509 frames in 90 s | 69,135 times |

The GPU stages limit the query: their threads infer all the time, their channels are full, and the pipelines in front
of them wait. Yet the GPU is busy about 30 % of the time. The same run without shrinking (NES_ONNXRUNTIME_ARENA_SHRINK=0,
4 sessions per model): det2 511 ms, mapper 561 ms per inference, stages done after 88 s instead of 106 s, GPU memory full
(40.4 GB), wall time 222 s. Shrinking costs some time but is not the main cause.

Per frame, det2 takes about 135-185 ms and the mapper about 145-175 ms of throughput in NES; det2 alone in Python took
151 ms per frame over this video's sizes (one session, one thread, with the planning on size changes), the mapper alone
40 ms at 22 helmets. Not checked yet: why the mapper is that much slower in NES (a candidate is its Loop, which evaluates
its condition on the CPU after each helmet and so waits for the GPU each time, while det2 runs concurrently).

### M4: what the GPU stages wait for (2026-11-30)

The CPU profile only sees threads while they run. `perf_offcpu.py` (commit 3d99151e17) uses a recording with the events
`cpu-clock/freq=49/` and `context-switches/period=1/` (both with call stacks; perf cannot read the scheduler tracepoints
here): a context switch starts a wait, the thread's next sample ends it, and the wait goes to the user-space stack at the
switch. Recorded for 20 s in the middle of the processing (all models on the GPU, 4 threads each, pool with shrinking):

```
perf record -e 'cpu-clock/freq=49/' -e 'context-switches/period=1/' -g -p <systest pid> -o OUT/offcpu.data -- sleep 20
perf script -i OUT/offcpu.data -F comm,tid,time,event,ip,sym,dso | python3 perf_offcpu.py DataSrc 25 4
```

The source threads (inference threads included) ran 41 s and waited 222 s. Most of the waiting is inside the CUDA driver in
management calls, not in waits for GPU work: `cuLaunchKernel` 29.5 s, `cuEventDestroy` 21.1 s and `cuEventCreate` 13.2 s
(events per run), `cuCtxGetLimit` from cuBLASLt 11.8 s and cuDNN 10.4 s, `cuMemAlloc`/`cuMemFree` 10.2 s,
`cuFuncSetAttribute` (cuDNN) 6.0 s. (About 39 s are CUDA's own idle helper threads, 35 s our source and backpressure
waits.) All 12 inference threads share one CUDA context; that the driver serializes these calls with a lock is inferred
from which calls block, not checked in the driver.

Threads per model, traced, otherwise the same:

| Threads per model | det2 per inference | mapper per inference | Stages done after | Query |
|---|---|---|---|---|
| 1 | 235 ms | 189 ms | 127 s | 219 s |
| 2 | 398 ms | 368 ms | 110 s | 197 s |
| 4 | 733 ms | 705 ms | 106 s | 195 s |

Time per inference grows nearly in proportion to the threads, so the throughput hardly changes: the GPU stages pass
through something that one thread uses at a time, while the GPU is busy 30-37 % of the time. Each frame makes many such
driver calls (a launch per kernel, events per run, cuDNN's queries per convolution; the mapper repeats them per helmet in
its Loop), so fewer calls per frame (batching several frames into one run, CUDA graphs) is the lever, not more threads.

### M4: transfers and the upper bound of one GPU (2026-11-30)

**Transfers are not the limit.** Per frame of 57594_000923 Sideline (mean det2 input 4.56 megapixels): det1 2.8 MB in
(uint8 frame) and 4.5 MB out, det2 about 55 MB in (float32 image) and 23 MB out, mapper 2.8 MB in and little out: about
88 MB per frame. At the 5 frames per second of the GPU runs that is about 0.44 GB/s, a few percent of PCIe 4.0 ×16
(about 25 GB/s from pinned memory, less from pageable memory).

**Upper bound without batching** (`gpu_roof.py`: each model alone, warm, same input size each run, batch 1):

| Model | Per inference | GPU busy |
|---|---|---|
| det1 | 14.1 ms | 93 % |
| det2 at 1600×2880 (mean Sideline size) | 68.5 ms | 93 % |
| det2 at 768×1408 (a typical Endzone size) | 17.7 ms | 92 % |
| mapper, 22 helmets | 33.9 ms | 59 % |

det1 and det2 alone are bound by GPU compute. One after another, a frame needs about 117 ms on a mean Sideline frame
(about 8.6 frames per second) and about 66 ms on an Endzone frame (about 15 per second). The GPU runs in NES reached about
5 frames per second on the Sideline video, about 60 % of that bound. Real time (59.94 frames per second, 16.7 ms per
frame) is about 7 times beyond this bound on Sideline and about 4 times on Endzone; reaching it needs more GPU work per
frame done faster (half precision, TensorRT, batching), a second GPU, or both, besides the CPU stages and steps 3-5.

### M4: what batching and hidden copies could gain on the GPU (2026-11-30)

`export_batched.py` exports det1 and det2 (heatmap form) as export_models.py does, but with a free batch dimension
(det1 frame [B, 720, 1280, 3]; det2 image [B, h·w·3] with one size per batch); the mapper takes a different number of
helmets per frame and cannot be batched without changing it. `bench_batching.py`: one session, one thread, warm, the same
input size each run (`results/bench_batching.txt`):

| Model | Batch 1 | Batch 2 | Batch 4 | Batch 8 |
|---|---|---|---|---|
| det1, ms per frame | 22.1 | 13.6 (1.63×) | 12.8 (1.73×) | 12.2 (1.81×) |
| det2 at 1600×2880, ms per frame | 71.9 | 68.2 (1.05×) | 66.8 (1.08×) | 64.6 (1.11×) |
| det2 at 768×1408, ms per frame | 26.1 | 16.9 (1.54×) | 16.3 (1.60×) | 15.7 (1.66×) |

A frame's outputs in a batch differ from its outputs alone by up to 0.34 (pixel units of boxes and offsets); ONNX Runtime
runs convolutions in TF32 on the A100 by default, and the algorithm differs with the batch size. Not checked against the
score.

Copies, det2 at 1600×2880, batch 1: 69.9 ms with inputs and outputs in host memory, 60.8 ms with them on the GPU
(IoBinding): the copies cost 9.1 ms per frame, the most that asynchronous copies from pinned memory could hide (13 %).

So batching helps small inputs (det1, Endzone-size det2: 1.6-1.8×) and hardly the large Sideline det2, which is bound by
GPU compute already; hidden copies gain at most 13 % of det2. With batch 8, a mean Sideline frame would still need about
111 ms (det1 12 + det2 65 + mapper 34) instead of 117 ms; an Endzone frame about 62 ms instead of 66, of which the mapper
is more than half.

### M4: the mapper without the crop Loop (2026-11-30)

The mapper's ONNX Loop comes from `tf.image.crop_and_resize` (bilinear) in K_mat's `model.py` (`crop_resize_layer`,
`larger_crop_resize_layer`): ONNX has no exact equivalent, so tf2onnx loops over the boxes. `export_mapper_noloop.py`
replaces it before the models are built by `crop_and_resize_gather`: TensorFlow's kernel arithmetic for all boxes at once
(sample positions y1·(H−1) + y·(y2−y1)·(H−1)/(crop_h−1), floor/ceil neighbours, the same interpolation order, the
extrapolation value outside the image) with GatherND. Against `tf.image.crop_and_resize` on random images and boxes
(also reaching outside the image, crop sizes 16×16, 24×16, 128×96, 1×5): difference 0. The exported mapper.onnx
(`/data-ssd/lukas/kaggle-nfl/m2/onnx-noloop`) has no Loop and 12 GatherND nodes.

`compare_mapper.py` (`results/compare_mapper_noloop.txt`): outputs against the original mapper.onnx on the same inputs
(ONNX Runtime, CPU) differ by at most 1.8e-4 (location), 2.1e-5 (simmat), 7.6e-6 (teamvec). On the GPU, alone, warm:

| Helmets | Original | Without the Loop | GPU busy |
|---|---|---|---|
| 5 | 19.5 ms | 16.6 ms | 68 % → 72 % |
| 22 | 32.5 ms | 17.4 ms | 61 % → 77 % |
| 40 | 46.6 ms | 17.8 ms | 59 % → 85 % |

M4 (compiled, all models on the GPU with 4 threads, pool with shrinking; M4_ONNX_DIR=/data-ssd/lukas/kaggle-nfl/m2/onnx-m4-noloop,
which links the loop-free mapper.onnx next to the original SavedModel directory): 184 s instead of 195 s, the same rows in
the submission (weighted 0.9828). Trace (`results/m4_gpu_inference_trace_noloop.png`): the mapper now waits for input
at times (94 % busy), det2 infers all the time and limits the query. Inside NES the mapper still takes 588 ms per inference
(17 ms alone): the contention of the concurrent sessions in the CUDA driver (see above) slows every model.

### M4: one GPU run at a time, and what a single run costs in NES (2026-11-30)

Question: do the concurrent sessions slow each other in the CUDA driver, so that one GPU run at a time (one GPU thread)
is faster? Prototype options of the CUDA backend: NES_ONNXRUNTIME_SERIALIZE=1 makes all GPU runs of the process (all
models) take one lock; NES_ONNXRUNTIME_STATS=1 prints per model at the end the runs, the sessions, the runs that had to
plan new input shapes on their session, and the mean time of the waits and of `Run` itself. `run_m4_gpu_trace.sh NAME`
runs the traced M4 of 57594_000923 Sideline (compiled, 64 GB, loop-free mapper, 4 threads per model) and checks the rows.

```
NES_ONNXRUNTIME_SERIALIZE=1 run_m4_gpu_trace.sh trace6_serialize_stats
uv run plot_gpu_serialize.py results/m4_gpu_serialize.png
```

| Variant | Wall time | GPU busy | det1 / det2 / mapper per Run | Runs with new shapes (det2 / mapper) |
|---|---|---|---|---|
| Concurrent, 32 sessions per model, shrinking (trace4_noloop) | 184 s | - | - | - |
| Concurrent, 96 det2 sessions | 195 s | 34 % | 187 / 559 / 316 ms | 152 / 31 |
| One run at a time, 32 sessions, shrinking | 258-260 s | 28-29 % | 36.5 / 223 / 76.3 ms | 166 / 33 |
| One run at a time, 4 sessions, no shrinking | 359 s | 16 % | 26.7 / 242 / 259 ms | 418 / 390 |

All runs gave the same rows as trace4_noloop. `results/m4_gpu_serialize.png`:

- **One run at a time is slower** (258 s against 184 s), and the GPU stays as idle as before (28 %). So the overlap of
  the concurrent sessions is not the problem. The concurrency hides part of the CPU-side cost of each run.
- **A single run is slow in NES even alone:** det1 36.5 ms (14 ms alone in Python), det2 223 ms (81 ms in Python at an
  unchanged size), mapper 76 ms (17 ms).
- **det2 plans on a third of its runs.** A session keeps the cuDNN setup of its last input shape only. det2's size
  changes from frame to frame, and with 4 threads one size needs up to 4 sessions, so even 96 sessions plan on 152 of
  509 runs. The mapper's input shape changes with the number of helmets: with 4 sessions it plans on most runs (259 ms).
- **Shrinking costs about 10 ms per det1 run** (36.5 against 26.7 ms); without it, the GPU memory is full (39.7 GB).

`det2_replan.py` (`results/det2_replan.txt`; det2 alone, one session, the first 120 frames of the video in order: 16
sizes, 62 changes): 81 ms at an unchanged size, 245 ms after a size change with the heuristic algorithm search, the same
without the maximum cuDNN workspace. Without a search (`DEFAULT`), every run takes about 1.6 s and the outputs differ
by up to 0.76. `det2_replan_profile.py` (ONNX Runtime's profile; two sizes that alternate, both in the algorithm cache):
the extra time is inside the `Conv` nodes (about 220 of 247 ms of kernel time per run). The algorithm cache does not
remove it: cuDNN's per-shape setup is held for the last shape of the session only.

So a GPU thread of its own would not gain throughput. The levers are fewer input shapes for det2 (size classes with
padding, so that each pool session keeps one shape) and less work per run (no shrinking with a memory pool shared by
the sessions, pinned inputs), or an engine that handles dynamic shapes without a new setup per shape (TensorRT with an
optimization profile, which also allows half precision).

### M4: the models on TensorRT (2026-11-30)

ONNX Runtime's TensorRT provider (TensorRT 10.9.0.34, the version ONNX Runtime 1.22.0 is built against, from the pip
package `tensorrt-cu12-libs`; `ort_gpu_env.py` now adds its directory) compiles the ONNX graphs into engines with fused
kernels. One optimization profile (min, opt, max shape) covers all input shapes, so a new shape needs no new setup.
For det2's shape tensor `hw`, the profile gives its values: `image:1x13824000,hw:1600x2880`. Engines are cached
(`/data-ssd/lukas/kaggle-nfl/m2/trt-cache`). A build takes about 2-3 minutes in FP32 and 5-6 minutes in FP16, and a cached
engine loads in about 7 s.

Alone in Python (`trt_det2.py`, `trt_det1_mapper.py`; `results/trt_det2.txt`, `results/trt_det1_mapper.txt`), time
per run with the CUDA provider / TensorRT FP32 / TensorRT FP16:

| Model | CUDA provider | TensorRT FP32 | TensorRT FP16 | Largest output difference to the CUDA provider (FP32 / FP16) |
|---|---|---|---|---|
| det1 | 14.3 ms | 11.3 ms | 8.9 ms | 1.8 / 4.0 |
| det2, size as the run before | 81 ms | 55 ms | 41 ms | 1.3 / 4.1 |
| det2, size changed | 245 ms | 52 ms | 41 ms | |
| mapper, new helmet count each run (profile 1-128) | 289 ms | 14.4 ms | 10.0 ms | 0.005 / 0.49 |

det2 ran over the first 120 stage-2 sizes of 57594_000923 Sideline, in frame order (profile 192×320 to 2240×3968). The
mapper with the CUDA provider also sets up again when the helmet count changes. That explains its 76 ms per run in NES.

In NES (prototype): NES_ONNXRUNTIME_TENSORRT=1 makes the GPU sessions use the TensorRT provider (the CUDA provider takes
what TensorRT cannot), NES_TENSORRT_FP16=1 allows half precision, NES_TENSORRT_CACHE sets the engine cache. The profile of
a model with dynamic inputs is the file `<model>.onnx.trt-profiles` (three lines: min, opt, max).
`/data-ssd/lukas/kaggle-nfl/m2/onnx-m4-trt` holds the models of onnx-m4-noloop and the profiles of det2 and the mapper.

```
S="'GPU' AS DEVICE, 4 AS THREADS, 4 AS SESSIONS"
NES_ONNXRUNTIME_TENSORRT=1 [NES_TENSORRT_FP16=1] NES_TENSORRT_CACHE=/data-ssd/lukas/kaggle-nfl/m2/trt-cache \
  M4_ONNX_DIR=/data-ssd/lukas/kaggle-nfl/m2/onnx-m4-trt M4_SET_DET1="$S" M4_SET_DET2="$S" M4_SET_MAPPER="$S" \
  run_m4_gpu_trace.sh trace9_trt_fp32_build|trace10_trt_fp16
uv run plot_m4_trt.py results/m4_trt.png
```

M4 on 57594_000923 Sideline, compiled, 4 threads and 4 sessions per model (`results/m4_trt.png`; phases from the file
times and the inference trace):

| Provider | Wall time | Startup | Frames through the models | After the last frame | GPU busy | Score (unweighted) |
|---|---|---|---|---|---|---|
| CUDA (trace4_noloop) | 184 s | 32 s | 96 s | 56 s | - | 0.9828 (0.9540) |
| TensorRT FP32 | 148 s | 38 s | 54 s | 55 s | 20 % | 0.9829 (0.9541) |
| TensorRT FP16 | 135 s | 38 s | 43 s | 54 s | 13 % | 0.9838 (0.9567) |

With FP32, 154 of 10,229 submission rows differ from the CUDA provider's. The score moves by less than the 0.002 that
TensorFlow's random numbers alone cause (see M3), for FP16 too. The FP32 run already loaded all engines from the cache.

- The frames pass in 43 s with FP16 (11.8 frames per second, before 5.3). The GPU is idle most of the time, and det1
  waits 33 s for input: the stages in front of det1 limit now.
- Inside NES one run still takes far longer than alone (FP16: det1 187 ms, det2 256 ms, mapper 190 ms, with 4 concurrent
  runs per model). This is not on the critical path any more.
- Startup (38 s, 6 s more than before: 12 sessions load engines) and the work after the last frame (54 s) are now
  92 of 135 s.

**Correction: GPU busy over the frames only.** The "GPU busy" values of the M4 runs in this and the earlier sections are
means over the whole run of `nvidia-smi` samples (one per second), including startup and the work after the last
frame, when the GPU is idle (0-1 %). Over the frames only (from the inference trace): CUDA provider (trace4_noloop) 68 %,
TensorRT FP32 53 %, TensorRT FP16 38 %; over the whole run 35 / 20 / 13 %. The 92-93 % of `gpu_roof.py` is one model
alone, run back to back on the same input: the upper bound, not a value from NES. With TensorRT the GPU work per frame is
smaller, and the stages in front of det1 now set the frame rate, so the GPU waits more of the time.

### M4: why the GPU is not fed faster (2026-11-30)

TensorRT FP16, 4 threads and 4 sessions per model, 57594_000923 Sideline. Two perf recordings of 15 s in the frame phase
(started when the GPU became busy; `cpu-clock/freq=199/` and `context-switches/period=1/` with call stacks, analyzed with
`perf_offcpu.py`):

1. **With GPU arena shrinking** (`/data-ssd/lukas/kaggle-nfl/m4/offcpu3.data`): the inference threads ran 75 s and
   waited 152 s. 51 s of the waits were in TensorRT's `cuFuncSetAttribute`, 19 s in `cuMemAlloc`/`cuMemFree`. The
   allocations come from ONNX Runtime's arena (`cudaMalloc`) and its shrinking after each run (`cudaFree`). `cudaFree`
   waits for the GPU and blocks the other threads' driver calls meanwhile. With NES_ONNXRUNTIME_ARENA_SHRINK=0 one run
   takes about half the time (det1 187 → 49 ms, det2 256 → 126 ms, mapper 190 → 73 ms). GPU memory peak 10.6 GB, same
   rows, frames 43 → 37 s.
2. **Without shrinking** (`offcpu4.data`): all three inference stages now wait for input (det1 52 s, det2 47 s, mapper
   56 s over their 4 threads). The 32 worker threads are on the CPU most of the time. By the innermost function,
   their CPU time is `memmove` 38 %, JIT code (queries and Codon UDFs; no symbols) 34 %, `memset` 12 %, `munmap` 8 %.
   About a third of the `memmove` time is in `TupleBufferRef::getRecordBufferStore` (the copy of VARSIZED values on
   emit). The rest of the copies and the zeroing is called from JIT code. The waits of the workers are mostly in `mmap`
   inside `malloc` (69 s), freeing the UDF call scratch blocks (`CallScratch::LargeBlock`, 41 s) and a mutex in the
   module call of the UDFs (51 s).

The large values per frame: the frame (2.8 MB uint8) travels with the row through all stages, and `resize_bicubic`
makes det2's input of about 55 MB (float32) at the mean Sideline size. glibc serves blocks this large with `mmap`, so
each one is new memory: the kernel zeroes its pages on the first write, and `munmap` returns it after use. That the
55 MB image causes most of the copies is inferred from the sizes; the profile cannot attribute the JIT code.

Test: glibc keeps freed memory (`MALLOC_MMAP_MAX_=0 MALLOC_TRIM_THRESHOLD_=68719476736 MALLOC_TOP_PAD_=1073741824`,
with NES_ONNXRUNTIME_ARENA_SHRINK=0): frames 31 s, same rows.

| Run | Wall time | Startup | Frames | After the last frame | GPU busy during the frames |
|---|---|---|---|---|---|
| trace10_trt_fp16 (shrinking) | 135 s | 38 s | 43 s | 54 s | 38 % |
| trace11_trt_fp16_noshrink | 129 s | 38 s | 37 s | 54 s | 39 % |
| trace12_trt_fp16_noshrink_nommap | 122 s | 37 s | 31 s | 55 s | 46 % |

`results/m4_feed.png`. The frames now pass at 16.4 per second. The CPU work per frame in front of det2 limits:
mostly moving and clearing memory for large values. Not done yet:
- det2 could take the frame (2.8 MB uint8) and do the bicubic resize itself on the GPU. This removes the 55 MB image
  from the CPU.
- NES could reuse large buffers instead of new memory per value.
- An emit could pass VARSIZED values on without a copy.

### M4: det2 resizes the frame itself (2026-11-30)

det2's input was the frame resized by the UDF `resize_bicubic` on the CPU: float32, about 55 MB per frame at the mean
Sideline size (1600×2880: the zoom to helmets of about 25 pixels, 5.0 times the pixels, and 4 bytes instead of 1 per
value). `export_det2_resize.py` exports det2 with the resize inside (`resize_bicubic_gather`): inputs frame (uint8
[1, 720, 1280, 3], 2.8 MB) and hw. It is the arithmetic of the UDF (TensorFlow's keys table, weights outside the image
dropped and normalized, y first, then x, each tap added in float32 in the same order) with Gather. The sample
positions and table offsets are int32 constants for every output size 64·k (k = 1..62), computed with the UDF's float32
arithmetic. stage2_hw only gives multiples of 64, so other sizes are not supported. Computed in the graph, TensorRT FP16
evaluated the positions in half precision: wrong pixels, NaN in the outputs. Computed exactly in int32, they differed
from TensorFlow's float32 rounding at some sizes (up to 7.6e-4).

- Resize against `tf.image.resize(method="bicubic")` at 1600×2880, 768×1408, 320×512, 2240×3968: 0 different values.
- `check_det2_resize.py` (`results/check_det2_resize.txt`), against the old det2 on the CPU fed with TensorFlow's resize:
  CPU provider at most 1.8e-4 (offsets); TensorRT FP32 0.36 and FP16 2.55, the same order as the old det2 on TensorRT.
  TensorRT FP32 / FP16 at 1600×2880: 44 / 23 ms per run (old det2 with the image input: 55 / 41 ms).

M4 (gen_m4_test.py with M4_DET2_RESIZE=1, models in `/data-ssd/lukas/kaggle-nfl/m2/onnx-m4-trt-resize` with the profile
`hw:192x320 / hw:1600x2880 / hw:2240x3968`, TensorRT FP16, no arena shrinking, glibc keeps freed memory; trace13 and
trace14): frames through the models 22-23 s (before 31 s), the query 38 s (before 46 s), score 0.9827 (unweighted 0.9537;
531 rows differ from trace12). det2 runs no longer plan per shape (4 of 509 runs with new shapes: one per session).

**Correction of the phases above.** systest prints the query's own run time ("FAILED in ... ms"; FAILED only as the
expected result is a placeholder). What I called "after the last frame" is mostly the shutdown of the worker after the
query, not query work. During the shutdown, the main thread is in `NodeEngine::~NodeEngine` → `BufferManager::destroy()`,
which reads the control block of every buffer in the pool (64 GB budget). A profile of 20 s of this phase
(`after1.data`) shows only that thread busy. The query times:

| Run | Query | Whole systest process |
|---|---|---|
| CUDA provider (trace4_noloop) | 106 s | 181 s |
| TensorRT FP16 (trace10) | 59 s | 132 s |
| + no arena shrinking, glibc keeps freed memory (trace12) | 46 s | 113 s |
| + det2 resizes the frame (trace13 / trace14) | 38 s | 169 / 160 s |

That the shutdown takes 60-120 s because it touches pages of the 64 GB pool for the first time is not checked; it
does not count in the query time, but it slows each run. 509 frames in 38 s is 13.4 frames per second for the whole
query; real time for this video (509 frames at 59.94 per second) is 8.5 s.

**Shutdown and the memory budget.** The same run with a 32 GB budget (M4_MEMORY_BYTES=34359738368, trace16): query
38.2 s, the whole systest process 81 s instead of 160-169 s with 64 GB, same rows. The shutdown time grows with the
budget, the query time does not. With 16 GB the query fails ("Cannot allocate unpooled buffer of size 33980416").
`run_m4_gpu_trace.sh` takes M4_MEMORY_BYTES now (default 64 GB).

`plot_pipeline.py` draws the M4 query (sources, SQL operators, UDFs, models, joins and aggregations) with frame 250 of
57594_000923 Sideline after each stage (`results/m4_pipeline.png`, `.pdf`). It runs the models on the CPU; only the
final labels come from an NES submission.

**Pooled against unpooled memory.** `--worker.unpooled_memory_fraction` (default 0.5) splits the budget. In M4 the frames,
images and model outputs are VARSIZED and go to unpooled buffers; the pooled buffers hold only the row buffers. The
shutdown visits every pooled buffer. Same settings as trace13 (det2 resizes, TensorRT FP16, no shrinking, glibc keeps
freed memory), via M4_EXTRA and M4_MEMORY_BYTES:

| Budget | Unpooled fraction | Pooled | Query | Whole process | Rows |
|---|---|---|---|---|---|
| 64 GB | 0.5 | 32 GB | 38.3 s | 160-169 s | reference (trace13) |
| 32 GB | 0.5 | 16 GB | 38.2 s | 81 s | same |
| 32 GB | 0.95 | 1.6 GB | 39.6 s | 68 s | same |
| 32 GB | 0.99 | 330 MB | 39.2 s | 66 s | same |
| 20 GB | 0.95 | 1 GB | 38.2 s | 66 s | same |
| 16 GB | 0.99 | 170 MB | 38.9 s | 66 s | same |
| 16 GB | 0.999 | 17 MB | 38.7 s | 66 s | same |
| 16 GB | 0.5 | 8 GB | failed: no unpooled buffer of 34 MB | | |
| 8 GB | 0.99 | 80 MB | failed: cannot allocate buffer | | |

M4 needs few pooled buffers (17 MB were enough) and between 8.5 and 16 GB of unpooled memory. The query time does not
change. With a small pool, the whole process takes 66 s: about 28 s of startup, 38 s of query, and a short shutdown.

### M4: profile of the 38 s query (2026-11-30)

Setup as trace13 with 16 GB and unpooled fraction 0.999 (query1_profile; under perf the query took 40.8 s, same rows).
perf ran systest from its start (`M4_WRAP="perf record -k CLOCK_MONOTONIC -e cpu-clock/freq=99/ -e
context-switches/period=1/ -g -o /data-ssd/lukas/kaggle-nfl/m4/query1.perf.data --"`), on the clock of the inference
trace. `results/m4_query_profile.png` (data `results/m4_query_profile.csv`, `plot_m4_query_profile.py`) shows the cores
in use per second:

- **0-10 s, startup:** mostly the main thread.
- **12-37 s, the frames through the models (25 s):** 4-16 cores busy of 64, so the CPU no longer limits. From 25 to
  28 s, one worker thread runs LLVM code generation and the source and inference threads are idle: the frames stop for
  about 3 s. Nautilus compiles query pipelines on the worker threads during the query (26 CPU s of LLVM from 10 to
  28 s and from 37 to 43 s). The stacks are mostly cut off; the few complete ones show
  `TieredJITCompiler::compileTier` and `CompiledExecutablePipelineStage::start`. That the stall waits for such a
  compile is inferred from the timing, not proven.
- **37-60 s, steps 3-5 (23 s):** one worker thread runs `assign_video`, one call over all 509 frames (the window holds the
  whole video). Of its samples, 39 % have `memset` on the stack (94 % of these called from the Codon code), 36 % are in
  the kernel (page faults), 12 % in the Hungarian assignment (`solve_rectangular_linear_sum_assignment`). The RSS of the
  process grows from 28.6 to 39.4 GB during this call (rss1 run, sampled each second).

Why: the Codon UDFs allocate from `CallScratch` (nes-python-udf/functions/PythonUdfRuntime.cpp). An allocation moves a
pointer, a free does nothing, and the region is reset at the start of the next call. For a call per row that is
cheap. `assign_video` is one call for the whole video, so every array of every frame is new memory: about 11 GB, each
page faulted in and zeroed (each new 256 KB chunk by `std::make_unique<std::byte[]>`, and by Codon's `np.zeros`).
Earlier, steps 3-5 alone as a Codon UDF took 34.9 s for 472 frames of another video (M3 timing); that measurement
probably had the same cost.

### M4: the per-call UDF memory of assign_video (2026-11-30)

`nautilus_perf` (`--worker.default_query_execution.nautilus_perf=true`) crashed on M4 ("JIT session error: PerfState
not initialized", SIGSEGV): each Nautilus JIT started and ended LLVM's per-process jitdump writer. Nautilus patch 0005
(previous commit) fixes that and gives the linked UDF functions frame pointers. With it (`perf record -k mono`, then
`perf inject --jit`), the stacks of the assign_video thread are complete (median depth 32): 82-95 % of its time is in
`__nes_python_udf_5` (the lower of assign_video), `memset` is the innermost function in 42 %, the Hungarian solver in
14 % (26 % with what it calls). The Codon functions between the UDF and `memset` stay unnamed: the jitdump has records
for 30 functions only (Nautilus' own and the UDF entry points), not for the internal Codon functions. Not found why;
they have internal linkage and debug information.

The fix: `CallScratch` (nes-python-udf/functions/PythonUdfRuntime.cpp) keeps its first chunk of 256 KiB, so a call per
row behaves as before. A call that needs more gets chunks of twice the size of the previous one, up to 64 MiB; from 2 MiB
on they are anonymous mappings with MADV_HUGEPAGE (transparent huge pages are in madvise mode here): one page fault per
2 MiB instead of per 4 KiB, and no zeroing besides the kernel's (before, each 256 KiB chunk was zeroed by
`std::make_unique`). An allocation that fits the current chunk goes into the chunks. After a call, chunks up to 256 MiB
are kept for the next call.

M4, same settings as the 16 GB run (scratch1, scratch2): query **31.3 / 30.7 s** instead of 38.7 s, the whole process
56-58 s instead of 66 s, the same rows. UDF systests (Codon*, PythonUdfVarsizedTypes, PythonUdfNotNull): 147 queries
passed; CodonNestedUdfsLarge needs `testdata/large/nexmark/bid_653M.csv`, which is not here, and NumbaInline needs
NES_NUMBA_PYTHON.

### M4: the 3-4 s stall in the middle of the frames (2026-11-30)

In every M4 run, all det2 and mapper threads waited for input from about 12.3 s to 16.4 s after the first inference,
and resumed at the same instant; the whole process used about 0.1 cores meanwhile (stall3: perf with DWARF call
stacks). A stack dump of all threads during the stall (`gdb -batch -ex "thread apply all bt"`, stall4):

- One worker thread generated machine code: `llvm::orc::IRCompileLayer::emit` → `SelectionDAGISel`, holding
  `nautilus::compiler::mlir::llvm_jit_mutex`, a process-wide lock in nautilus' `MLIRExecutable`.
- The other workers waited for that lock in `ModuleFunction::resolve` → `MLIRExecutable::getInvocableFunctionPtr`
  (the first `execute` of a pipeline) or in `~MLIRExecutable` (pipelines of the finished det1 plan).

`NautilusModule::compile()` in `CompiledExecutablePipelineStage::start` traces, lowers and optimizes, but LLVM
generates the machine code only at the first lookup of a symbol, which the first `execute` did. For the pipelines
with the large Codon UDFs (the join with the tracking side and the lift of assign_video, the lower of assign_video)
that took seconds, under the process-wide lock, while tasks of all local queries needed the lock.

The fix (CompiledExecutablePipelineStage.cpp): `start()` looks the pipeline function up once
(`getExecutable()->getInvocableFunctionPtr`), so the code of the whole module is generated before the plan's sources
start. Interpreted pipelines have no executable and are not affected.

| Run | First inference | Last inference | Submission written | Process end | Rows |
|---|---|---|---|---|---|
| scratch1 / scratch2 (before) | 11.9 s | 34.8-34.9 s | 56.3 / 58.0 s | 56.2 / 57.9 s | reference |
| eager1 / eager2 | 12.2 s | 38.1 s | 53.7 / 53.8 s | 53.6 / 53.7 s | same |

Times from the start of the systest process. det2 now runs without a break (all frames after 13 s). The mapper starts
21 s after the first inference: its plan's `start()` now generates the code of the two large pipelines, one after the
other under the process-wide lock. Without that lock, they could be generated in parallel; not tried (it guards each
JIT's lookup and destruction, reason not documented).

The query time that systest prints ("FAILED in ... ms") fell to 15.8 s, but it no longer covers the whole query: the
local plans start one after another, and the mapper plan's start now holds the long code generation. From here on, the
time until the submission is written is the measure.

### M4: batching on TensorRT FP16 (2026-11-30)

NES runs every model with batch 1 (one frame per run; 4 threads per model). `trt_batching.py` measures the batchable
exports of export_batched.py on TensorRT FP16 in Python, one model alone, inputs in host memory, each (threads × batch)
for 4 s (`results/trt_batching_det1.txt`, `results/trt_batching_det2.txt`, `results/trt_batching.png`). det2 needs one
engine per size class: an engine for batch 1-8 or 1-4 up to 1600×2880 failed to build ("Could not find any
implementation" for a convolution in blocks_2); Sideline 1600×2880 builds with batch 1-2, Endzone 768×1408 with 1-8.

| Model, size | 1×1 | 4×1 (NES now) | best | best / 4×1 |
|---|---|---|---|---|
| det1, 720×1280 | 161 frames/s | 194 | 270 (4×4) | 1.39 |
| det2, 1600×2880 (mean Sideline) | 36 | 43 | 45 (4×2) | 1.03 |
| det2, 768×1408 (Endzone) | 116 | 154 | 193 (4×4) | 1.25 |

A frame's outputs in a batch equal its outputs alone (difference 0).

- Batching helps det1 and the Endzone sizes of det2, as with the CUDA provider. It does not help det2 at Sideline
  sizes: one A100 runs det2 at 1600×2880 at about 43-45 frames per second with nothing else on it (22-23 ms per
  frame), below the 59.94 of the video. In NES det2 reached 38.5 frames per second (26 ms per frame) while det1 and the
  mapper shared the GPU: close to that bound.
- For real time on Sideline videos det2 needs about twice the GPU: a second GPU (frames are independent, so det2 can
  split over GPUs), INT8 (accuracy to check), or smaller stage-2 sizes (changes K_mat's method).

### M4: two GPUs (2026-11-30)

The machine now has two A100 PCIe 40 GB (same PCIe host bridge). Prototype: NES_ONNXRUNTIME_DEVICES (e.g. `0,1`, default
`0`) lists the GPUs that a model's session pool spreads over; the k-th session runs on the (k mod n)-th GPU, and the
inference threads take any free session. All other settings as in eager1 (TensorRT FP16, det2 resizes, no arena
shrinking, 16 GB with unpooled fraction 0.999); runs gpu1x4, gpu2x4, gpu2x8; the same rows in all three.

Steady-state frames per second per stage (`plot_m4_two_gpus.py`, `results/m4_two_gpus.png`): the middle 60 % of each
stage's frames, by the end times of its runs in the inference trace. Over the whole active span the rates are lower,
because the first run of each thread waits for its session to be created (TensorRT engine loading, several seconds;
on two GPUs the "wait for session" of det2 averaged 28 ms per buffer for that reason).

| Stage | 1 GPU, 4 sessions | 2 GPUs, 4 sessions | 2 GPUs, 8 sessions |
|---|---|---|---|
| det1 | 58.5 | 90.3 | 86.3 |
| det2 | 34.8 | 66.6 | 74.3 |
| mapper | 114.5 | 166.8 | 159.5 |

- With two GPUs every inference stage runs above the video's 59.94 frames per second; det2 gains 1.9-2.1×.
- In this short query the stages hardly overlap (the mapper starts after det2 is done, as its plan starts later). In a
  long stream all three share the GPUs; the combined rate is not measured yet.
- The remaining stage below real time is steps 3-5 (assign_video, about 30 ms per frame on one thread, and run only
  after the last frame).

### M4: a longer input (the video four times) on two GPUs (2026-11-30)

`/data-ssd/lukas/kaggle-nfl/m4/videos/57594_000923_Sideline_x4.mp4`: the video concatenated four times without
re-encoding (2036 frames; `ffmpeg -f concat -safe 0 -i list_x4.txt -c copy`, the ffmpeg binary of the pip package
imageio-ffmpeg). `gen_m4_test.py` takes it with M4_VIDEO; frame numbers continue, and the tracking side matches the later
frames to the last tracking rows (the submission is meaningless after frame 509; this is for throughput only).

Two GPUs, 4 sessions per model (long_x4_gpu2x4). With 32 GB the query failed after about 1000 frames ("Cannot allocate
unpooled buffer"): the mapper's plan starts about 20 s after the first inference (its code generation), and det1 and
det2 results pile up meanwhile. With 128 GB it completed. Frames finished per 2 s:

```
det1      135 175 225 251 264 312 256 241 178   0 ...
det2       30  41  56  79  89 240 114  76  99 276 106  85 250 137  96 211  53
mapper      0   0   0   0   0   0   0   0   0   0  39 154 258 216 177 236 495 464
```

- While det1 runs as fast as the file allows (120-150 frames/s), det2 gets about 46 frames/s; after det1 is done, det2
  runs at about 87 and the mapper at about 111 frames/s while both share the GPUs.
- Steps 3-5 took more than 80 s for the 2036 frames after the last mapper result (submission after 118 s): about 40 ms
  per frame on one thread, the limit now.
- The file source does not model a camera: det1 races ahead and takes GPU time from det2. A real-time test needs the
  Video source paced at the video's frame rate.

### M4: backpressure through the inference sources (2026-11-30)

The pile-up of the 4× run (32 GB not enough) is what backpressure should prevent. The sinks do their part
(`BackpressureHandler::onFull` queues the buffer and applies pressure to the sources of the plan), and NES' source thread
stops taking buffers from a source under pressure. But the inference source's own threads appended finished buffers to
`results` without a limit: under pressure they kept taking input from their channel, so the channel never filled, the
sink in front never saw it full, and the pressure never travelled further upstream; the results (several MB per frame)
piled up in the source (det2's results waited up to 14 s there).

Fix (InferenceSource): an inference thread takes its next input only while fewer than THREADS results wait;
nextBuffer signals when it takes one. Now the pressure travels from the mapper back to det1 and the video source.

- The 4× video (2036 frames) completes with 32 GB (long_x4_bp), same rows as the 128 GB run; peak RSS of the process 78
  GB (TensorRT, CUDA and the memory glibc keeps).
- The 1× video gives the reference rows (bp_x1).
- The stages now run at one pace. After startup (about 20 s, until the mapper's plan runs), all three models together
  on two GPUs pass about 63 frames per second (2010 frames from second 20 to 52, frames finished per 2 s 86-198): just
  above the video's 59.94.

```
frames per 2 s (after the 20 s of startup):
det1     86  90  92 177 149 104  96 192 148 100 118 198 124  96 148  97
det2     83  89  91 182 146 103  98 193 146  99 121 198 125  93 151 111
mapper   72 101  91 175 156 100  97 189 152  98 113 205 125  96 141 128
```

### M4: steps 3-5 per frame, profiled alone (2026-11-30)

`cases/tracking_bench.py` (steps 3-5 of the 57583_000082 Endzone recording, 472 frames, in Codon in
nes-python-udf-runner; `python3 cases/make_tracking_diff_inputs.py /data-ssd/lukas/kaggle-nfl/m3/record_57583_000082_Endzone.bin`,
then `uv run --python 3.12 --with numpy==2.2.6 --with scipy==1.15.3 python ../fuzz/codon_diff.py cases/tracking_bench.py
--results /data-ssd/lukas/kaggle-nfl/m3/tracking_bench_s0.jsonl --timeout 2000`), 3 rounds within 0.1 %:

| Part | Seconds | Per frame |
|---|---|---|
| steps 3-5 | 9.91 | 21 ms |
| registration (ICP) | 9.32 | 19.7 ms |
| Hungarian solver (404,267 calls, about 857 per frame, 9.5 µs each) | 3.86 | 8.2 ms |
| final hard assignment of the trials | 1.09 | 2.3 ms |
| 4×4 solves (346,390 calls) | 0.44 | 0.9 ms |
| rest of the ICP (small numpy operations per trial) | about 3.8 | 8 ms |
| tracker, reassignment and the rest | about 0.6 | 1.3 ms |

Each frame's registration fits 100 random ICP trials (and 40-60 more when the fit is poor), 8 iterations each, with a
Hungarian assignment and a 4×4 solve per trial and iteration. The random start values of all trials are drawn before
the fitting (`icp_fitting` gets them as arrays), so the trials of a frame are independent: running them in parallel
gives the same results. The frames themselves stay sequential (start angle from the last 5 fits, team means, one
random stream). In the M4 query (Sideline video) steps 3-5 took about 30-40 ms per frame; not compared on the same
frames.

### M4: steps 3-5 in chunks with warm-up, offline (2026-11-30)

Idea: steps 3-5 depend on earlier frames only through short-memory state (tracker, the last 5 fitted rotations,
a smoothed position, the random stream), so chunks of C frames can be processed independently, each from a fresh state
after W warm-up frames before it, and give the rows of their C frames only (the labels are absolute player names, so
no stitching is needed). In NES this is a sliding window (size W + C, advance C), whose windows can run on different
worker threads.

`chunk_steps345.py` (CPython port, the 57583_000082 Endzone recording, 472 frames; each chunk with its own seed;
submissions in `/data-ssd/lukas/kaggle-nfl/m4/chunks/`, scored with score_submission.py; `results/chunk_scores.png`):

| Variant | Score | Unweighted | Labels equal to the sequential run |
|---|---|---|---|
| sequential, seed 111 | 0.9875 | 0.9597 | (reference) |
| sequential, seed 222 / 333 / 444 | 0.9884 / 0.9754 / 0.9872 | 0.9626 / 0.9204 / 0.9585 | 414 / 343 / 407 of 472 |
| chunks C=120, W=30 | 0.9914 | 0.9721 | 394 |
| chunks C=60, W=10 | 0.9881 | 0.9616 | 409 |
| chunks C=60, W=30 | 0.9845 | 0.9498 | 350 |
| chunks C=60, W=20 | 0.9431 | 0.9335 | 363 |
| chunks C=30, W=20 | 0.9430 | 0.9334 | 364 |

Accuracy per block of 30 frames: all variants are equal in frames 1-330; the differences are in frames 331-472, where
the sequential run with seed 333 also fails (0.74-0.81 per block) as the weak chunk variants do (0.73-0.83). No
variant loses accuracy at its chunk boundaries. On this video, chunking with warm-up behaves like another random seed;
the spread of the seeds alone (0.975-0.988) is as large as most differences, so one video does not decide it. The
time per frame grows by (W + C) / C (CPython: 81 s sequential, 99 s for C=120, W=30).

### M4: steps 3-5 in sliding windows in NES (2026-11-30)

`gen_m4_test.py` with M4_STEPS_WINDOW=C:W: the aggregate of steps 3-5 runs in `WINDOW SLIDING(ts, SIZE W+C MS, ADVANCE BY C
MS)` (ts counts frames), and `WHERE sub_frame + 100000 >= start + W` keeps the last C frames of each window (the
table UDF passes the window's `start` through), so every frame comes from exactly one window. Changes in the UDFs:
`run_video` starts the state at the window's first frame (`start_frame`), and `VideoState.finish` reassigns from
`start_frame` instead of frame 1 (a window starting later failed with KeyError 1). For a whole video both are frame 1:
the reference rows are unchanged (win_none). M4_VIDEO_PERIOD=P repeats the tracking every P frames for a concatenated
video.

1× video (two GPUs; time from the last mapper result to the end of the process, perf):

| Steps 3-5 | After the last mapper result | Score (unweighted) |
|---|---|---|
| one window | 10.8 s | 0.9827 (0.9537) |
| sliding, C=120, W=30 | 4.7 s | 0.9830 (0.9543) |
| sliding, C=60, W=10 | 3.5 s | 0.9835 (0.9557) |

4× video with repeating tracking (M4_VIDEO_PERIOD=509):

- One window: 39.7 s after the last mapper result for 2036 frames (about 19.5 ms per frame on one thread).
- Sliding windows (120:30 and 60:10): the query failed, "matrix contains invalid numeric entries" (NaN in the Hungarian
  solver). Not found yet in which window; a candidate is a window that contains the artificial jump where the
  concatenated video starts again, a few frames after its fresh start (the windows do not align with the 509 frames).
- In the sliding runs the worker threads run steps 3-5 only in the last seconds: the windows run in parallel, but they
  do not close during the stream. Probable cause (not checked here): the frames reach the aggregation through the join
  with the tracking table, which is complete only when the tracking side's one-hour window closes at the end of its
  stream.

### M4: the NaN in the sliding windows: races between concurrent Codon calls (2026-11-30)

The sliding-window runs on the 4× video failed in a different window each run (980, 500, 1340, 800; always one of the
first frames of a window): "matrix contains invalid numeric entries" or "cost matrix is infeasible" in the Hungarian
solver. Tools: `run_video` errors now name the frame, the window and the step; M4_DUMP_INPUTS=1 (`hex_bytes`) writes
the per-frame inputs of steps 3-5 (`/data-ssd/lukas/kaggle-nfl/m4/inputs/57594_000923_Sideline_x4.csv`; two runs gave
identical inputs); `replay_steps345.py` replays a window in CPython; `cases/window_replay.py` and
`cases/make_window_replay_inputs.py` run it in Codon in nes-python-udf-runner; the runner's new `--threads N
--thread-repeats R` calls the UDF from N threads at once and compares every result with the single-threaded one.

- The failing windows pass in CPython and in Codon in the runner (single thread), and the M4 run passes with one
  worker thread. Sequential calls on one thread give the same result every time.
- Window 500-569 in the runner with 4 threads × 3 calls: with the runtime as it was, the first call of every thread
  differed (4 of 4). Cause: `codonEnterModule` initialized a thread's new module instance through
  `codonEnsureModuleInitialized`, which returns at once when the module's flag is set; the flag is shared by all
  threads, so only the first thread ran the module's top-level code and the others ran on globals that were never
  initialized. Fixed (PythonUdfRuntime.cpp): each new instance runs the initializer (under the initialization mutex);
  the flag only records a failed initialization.
- With the fix, the first calls agree; later calls of a thread still differ while other threads run (calls 2 and 3:
  0 / 1 / 2 of 4). A second race, not found yet.

**Correction and cause (same day).** The per-frame trace (`cases/window_trace.py`: labels, fitted rotation and random
state per frame; the runner writes every differing result to NES_UDF_RUNNER_MISMATCH_DIR) showed that concurrent calls
diverge already in the window's first frame: the same random state, but a different fitted rotation (-0.01198 against
-0.01157 and others). A quarantine of the per-call scratch memory (previous calls' memory PROT_NONE, never reused) found
no access to freed scratch. The ICP's matrix products go through Codon's numpy to OpenBLAS (0.3.33, built with
USE_THREAD=0 and without USE_LOCKING): OpenBLAS's shared work buffers are not safe for concurrent calls from several
application threads in that configuration. Built with USE_LOCKING=ON (overlay port `vcpkg/vcpkg-registry/ports/openblas`,
the 0.3.33 port of the baseline plus that option), window 500-569 in the runner with 8 threads × 3 calls: 0 of 24
calls differ (before: all differed). The module initialization was not the cause: the `.initialized` flag is a mutable
global and moves into each thread's block as well; with locking OpenBLAS the runtime as it was gives 0 of 24 differing
calls too, so that change is reverted (the first calls that differed were OpenBLAS races as well).

M4 with locking OpenBLAS: the 4× video with sliding windows completes (C=60, W=10: 12.9 s after the last mapper result;
C=120, W=30: 6.5 s; one window: 39.7 s), the 1× video gives the reference rows, the Codon UDF systests pass.

### M4: windows after the stream-table join close during the stream (2026-11-30)

Before, the sliding windows of steps 3-5 closed only at the end of the stream: their watermark stayed 0. Two causes.

1. **No watermark assigner.** `LogicalPlanBuilder::checkAndAddWatermarkAssigner` added an assigner for a window only if
   the subplan had no assigner at all. In M4 the only assigners belong to the `t_ms` windows in the table subquery of the
   stream-table join, so the outer window on `ts` (and the `fts` and `ets` windows) got none. The table side of a
   stream-table join or of an ASOF join with a table does not carry its watermark to the join output. Now the check
   follows only the paths that carry watermarks: on those joins only the stream (left) side; a window aggregation or a
   window join counts as a source of watermarks.
2. **The joins renumbered their output.** With an assigner after the join, the window failed with "Out-of-order
   timestamps": the stream-table join and the ASOF join gave each output buffer a new sequence number from a counter, in
   the order in which the worker threads reached them. The sources and the inference sources keep the input order in
   their sequence numbers; the joins lost it. Now both joins keep the stream side's origin and sequence number (origin
   inference passes the stream child's origins through). Table buffers emit nothing of their own. Pending stream rows
   (waiting for the table) keep their origin and sequence number and are released later as further chunks of that
   sequence; the handler counts input chunks and pending rows per sequence and sets the last-chunk flag on the emission
   after which the sequence is complete. Chunked input works as well.

Two runtime details came up. `ExecutionContext::setLocalOperatorState` keeps the first state of an operator (`emplace`), so
a second open of the operators after the join in one invocation used the first state (found with Undo: the window build
finished a lower bound that its open had not registered). And Nautilus did not finish tracing the release loop: a loop
head is known by its tag and the hash of the values alive there, and the states of the operators after the join stayed
alive with new values in every iteration. The release now drops the local states after each emission
(`clearLocalOperatorStates`); the pipeline compiles in about 2 s again.

The looped input broke the "no out-of-order data" rule: `M4_VIDEO_PERIOD` set `fts = (frame % P) + 100001`, so the frame
time went back at every loop. Now the frame time keeps rising (`frame + 100001`), the tracking table holds one copy per
loop, shifted by k × 509 frames, and the ASOF key includes the loop (`player_key_loop`), so loop k matches only copy k.
All event times share one axis, which the TIME clause below needs.

Tests: new systest `nes-systests/operator/join/StreamTableJoinWindow.test` (failed in 3 of 5 runs before: a stream-table
join followed by a window; and the M4 shape with a window in the table subquery and a time field computed after the
join); 5 of 5 passes in compiled and interpreter mode on one and two nodes. All join systests pass in both modes.

M4 (`run_m4_gpu_trace.sh`, TensorRT FP16, two GPUs, 4 threads and 4 sessions per model): the 1× video gives the same rows as
before; the 4× video with 120:30 windows gives the same 40927 rows as before (run `blas_x4_w120`), and the result file now
grows while the mapper runs and is complete 3.5 s after the last mapper result (before: 6.5 s, all output after the end).
The first output comes about 13 s after the first mapper result: the outer stream-table join has no TIME clause, so its
stream rows wait until the tracking table is sealed (about 30 s), and the window's watermark moves only when these
sequences are complete (32.9 s). A TIME clause on that join would let output start earlier.

![Progress of the 4x run](results/m4_watermark.png)

Run directories: `/data-ssd/lukas/kaggle-nfl/m4/wm8` (1×), `wm11` (4×, output sampled, `output_growth.txt`), `wm12` (4×,
watermark log). Plot: `uv run plot_m4_watermark.py results/m4_watermark.png TITLE "4x video=/data-ssd/lukas/kaggle-nfl/m4/wm11"`.

### M4: the frame-tracking join per frame (TIME clause) (2026-11-30)

`M4_JOIN_TIME=1` gives the join of the frames with the tracking table `TIME(f_ts, t_ts)`: a frame's rows are joined as soon
as the tracking table holds that frame, not only after the whole table is sealed. The tracking is grouped in one window per
frame (1 ms on the frame-time axis, `t_ts` = window start) instead of one window of an hour. The stream time `f_ts` is
`fno + 100000`, the axis of the frame time and of the steps windows.

4× video, 120:30 windows, same configuration as above: the first output comes 26.2 s after the first inference instead of
34.2 s (the first mapper result comes at 21.5-21.8 s); after that, output follows the mapper, and both runs are complete
3.4 s after the last mapper result. Rows: 4× with and without the TIME clause equal the earlier 4× run (40927 rows); 1×
with the TIME clause (one window) equals the reference rows.

![TIME clause on the frame-tracking join](results/m4_join_time.png)

Run directories: `/data-ssd/lukas/kaggle-nfl/m4/wm13` (4×, without), `wm14` (4×, with), `wm15` (1×, with). Plot: `uv run
plot_m4_watermark.py results/m4_join_time.png TITLE "join after the whole table=.../wm13" "join per frame (TIME)=.../wm14"`.

### M4 under long load: all training videos, twice (2026-11-30)

`stitch_inputs.py` concatenates the 120 training videos (all h264, 1280×720, 59.94 fps; streams copied) LOOPS times and
writes per-frame and per-segment tables; `gen_m4_test.py` with `M4_STITCHED=DIR` runs them as one stream. A segment is one
video in one loop:
- Each segment has its own block of 120000 frames on the frame axis (`fno = segment · 120000 + local frame`): event time
  never goes back, segments never overlap, and since 120000 is a multiple of the window advance, the steps windows of a
  segment align as in a run of that video alone.
- The tracking file holds each segment's tracking on a synthetic rising timeline (one hour per segment); snap, players and
  the ASOF key are per segment; steps 3-5 are grouped per segment, so a tracker run never spans two videos.
- The view comes from the frame table. Python's CSV writer ended lines with `\r\n`, so the view was `Sideline\r` and the
  tracker took the Endzone branch; with `\n`, a segment gives exactly the rows of the video alone.

The first long run needed two engine fixes (committed): a window on another time field than the watermark that reaches it
now gets its own assigner, and the assigner defines the watermark from its own field. Also found, not fixed: an error thrown
while a worker holds the stream-table join's lock (taken via invoke) leaves the lock held; the other workers block and the
process does not exit.

Run (`long3`, 64 GB, 10 % pooled, two GPUs, 4 threads and sessions per model, 120:30 windows): 104282 frames (29 minutes of
video) in 1150 s, about 92 frames per second, 1.5 times real time. det1, det2 and the mapper run in lockstep; the mapper is
the busiest (96 % of its threads' time), the GPUs are 70 % busy on average. Memory stays at about 45 GiB (peak 50.8 GiB) over
the whole run. Score over all 120 videos: 0.938 (unweighted 0.938); both loops give identical rows.

![Throughput under long load](results/m4_long_throughput.png)
![Memory under long load](results/m4_long_memory.png)

### M4 live: a Video sink in NES (2026-11-30)

New sink plugin `Video` (`nes-plugins/Sinks/VideoSink`, libav from the vcpkg FFmpeg): it takes NATIVE buffers whose first
VARSIZED field is an RGB24 frame, restores the order of the sequence and chunk numbers (worker threads hand buffers over in
any order), converts to YUV420 (swscale), encodes MPEG-4 Part 2 (the FFmpeg build has no H.264 encoder) and muxes MPEG-TS to
a file or a network URL. With `tcp://0.0.0.0:9999?listen=1`, a background thread waits for a viewer; frames are dropped
while none is connected, a new viewer starts with a key frame, and a slow viewer backpressures the query.

`M4_LIVE=URL` makes the M4 query draw its result into the video: a table UDF `frame_boxes` turns each steps window's result
into one row per kept frame (also frames without boxes), a second video source on the same file joins them per frame (TIME
clause), `draw_boxes` (Codon) draws the boxes and labels (5×7 bitmap font; orange home, light blue visitors), and the frames
go `INTO Video(...)`. Watch with `ffplay tcp://HOST:9999` (through `ssh -L 9999:localhost:9999 HOST`).

Checked: a file of the 1× video has all 509 frames and decodes without errors; streamed over TCP, a recording client got
all 509 frames.

![A frame of the live video](results/m4_live_frame300.png)

### M4 live: why the video froze (2026-12-01)

Watching the live video (stitched input) with ffplay, it froze for seconds at a time. Per-frame sink trace
(`NES_VIDEO_SINK_TRACE`), 12 stitched videos, a client that reads at the video rate (`ffmpeg -re`):
- The analysis itself stopped: det1, det2 and the mapper were idle at the same moments, 26.6 s in 24 gaps over 100 s.
  Without the live branch the same input had no gaps; more memory (256 GB) and a client without backpressure did not change
  them.
- An off-CPU profile showed why: on average 8 of 32 worker threads waited for the Video sink's lock (it encoded inline,
  under one lock) and 6 for the lock of the join that attaches the boxes to the pixel frames (a release ran the operators
  after the join, `draw_boxes`, for a whole window while holding the lock). At peaks no worker thread was left for the
  pipelines that feed the models.

Fixes: the sink only queues buffers (64) in `execute` and an encoder thread orders, encodes (4 slice threads) and writes
them; a full queue backpressures like the TCP sink. The stream-table and ASOF joins end their pipeline with an emit, so the
operators after them run in their own tasks, outside the join's lock. That exposed a bug in the pipelining phase: a forced
new pipeline got an emit with the output schema of the operator after the break instead of the one before it.

Same measurement after the fixes: player stalls from 8 (14.2 s, up to 4.8 s) to 2 (1.1 s, both in the first 320 frames);
the remaining mapper pauses are backpressure from the viewer (the query runs ahead of the video). The frames still reach the
sink 4-7 s after the mapper: a frame waits for its steps window (150 frames) and for steps 3-5 over it.

![Arrival at the sink and playback, after the fixes](results/m4_live_latency_fixed.png)

## M5: the ensemble of four detectors (2026-12-01)

K_mat's final solution runs four stage-2 detectors (EfficientNetV2 S, M, L, XL) per frame. Each detector has its own mapper
call, registration and tracker; the per-frame box fusion in his code is commented out. After the last frame,
wbf_ensemble_reassign_player_label fuses the four trackers (boxes and player votes). M4 used only det_v2s. Overview: M5_OVERVIEW.md.

### M5: speed of the four detectors on one GPU (2026-12-01)

Commit 49947df276. `export_det2_resize.py` with `DET2_BACKBONE=effv2s|effv2m|effv2l|effv2xl` exports each detector with the
resize inside (25.7, 60.3, 125.8 and 215.7 M parameters). `m5_det2_speed.py` builds a TensorRT FP16 engine through ONNX
Runtime 1.22.0 (hw profile 192x320 / 1600x2880 / 2240x3968; one engine build takes 7-9 min) on one A100, compares the
outputs on two test frames with TensorFlow, and counts frames per second for 10 s with the input in host memory, with 1 and
with 4 threads on one session. Log: `results/m5_det2_speed.txt`.

- All four match TensorFlow at FP16 precision: the mean offset difference is 0.02-0.08 px (largest single value 0.6-8 px,
  offsets go up to 50 px), the center heat map differs by less than 0.007.
- 4 threads give the same frames per second as 1 thread: one detector keeps the GPU busy.
- Frames per second at Sideline size (1600x2880): 42, 30, 21, 16; at Endzone size (768x1408): 133, 97, 70, 54.
- For 59.94 frames/s, the four detectors alone need 10.1 A100s at Sideline size and 3.0 at Endzone size. det1 and the
  mapper come on top. With 2-3 GPUs the ensemble cannot run in real time at full resolution. Options: a smaller input,
  fewer models (e.g. S+M: 3.4 GPUs at Sideline size), or the ensemble only on every k-th frame.

![Frames per second of each detector, and A100s for all four at the video rate](results/m5_det2_speed.png)

### M5: batching, smaller inputs and INT8 for the detectors (2026-12-01)

**Batching** (`m5_det2_batch.py`, det_v2xl exported with `DET2_BATCH=1`, one TensorRT FP16 engine for batch 1-8, one thread,
`results/m5_det2_batch.txt`): batch 8 gives 1.10× the frames per second at Sideline size (15.6 → 17.1) and 1.23× at
Endzone size (52 → 64). One frame already fills the A100 at these sizes. Each frame's outputs in a batch are bit-identical
to its outputs alone.

![det_v2xl frames per second by batch size](results/m5_det2_batch.png)

**Accuracy against labels** (`m5_eval_set.py`: 240 frames of 6 training plays, both views, 20 per video, 4657 labelled
helmets; the input size per frame is the pipeline's stage2_hw from det1; `m5_det2_accuracy.py`: stage2_boxes, then average
precision at IoU 0.35; `results/m5_det2_accuracy.txt`). The detectors may have seen these videos in training, so the
absolute values are optimistic; the comparison between variants holds.
- The pipeline's input size changes per frame (it scales the frame so that helmets are about 25 px): 320x576 to 1920x3392,
  mean 809x1465. At these sizes one frame takes 13.3 (v2s), 14.2 (v2m), 18.3 (v2l) and 23.8 ms (v2xl) with one thread,
  including the copies and the change of the input size between frames. The 1600x2880 of the speed measurement above is
  near the largest size; the mean frame is 3.9× smaller.
- At full scale all four have nearly the same AP: 0.974 (v2s), 0.976 (v2m), 0.978 (v2l), 0.978 (v2xl).
- A smaller input loses accuracy fast: v2xl at scale 0.9 0.964, 0.8 0.935, 0.7 0.854, 0.6 0.664, 0.5 0.246. The time
  per frame drops less than the pixel count (scale 0.8: 0.64× the pixels, 0.81× the time).
- Sum of the four at full scale: 69.6 ms per frame, so 4.2 A100s for the ensemble's detectors at 59.94 frames/s (not
  10, as the fixed Sideline size suggested). det1 and the mapper come on top.

**INT8** (det_v2xl): TensorRT 10.9 cannot build the implicit INT8 engine (calibration cache from TensorRT's entropy
calibrator, `m5_det2_calibrate.py`, 240 frames of 10 other plays at 896x1600): "Could not find any implementation" for the
stem convolution behind the resize, also with the stem's ranges removed or the stem forced to FP32.
Explicit quantization instead (`m5_det2_qdq.py`: Q/DQ before the 458 convolutions after the stem with the calibrated scales,
per-channel weights): AP 0.975 at full scale (FP16 0.978), but slower: 42.3 ms per frame (FP16 23.8), 8.1 frames/s at
1600x2880 (FP16 15.6). Q/DQ only at the convolution inputs leaves the SiLU, the squeeze-excitation and the residual adds
outside the INT8 kernels, so TensorRT adds conversions. A placement that TensorRT can fuse (e.g. NVIDIA Model Optimizer)
is not tried.

![Average precision against GPU time per frame](results/m5_det2_accuracy.png)

### M5: the ensemble in NES, scored on all training videos (2026-12-01)

The ensemble as K_mat runs it (`M5_OVERVIEW.md`):
- Each detector gets its own mapper call, registration and tracker.
- After the last frame, `wbf_ensemble_reassign_player_label` fuses the trackers.
- The query (`gen_m4_test.py` with `M5_MODELS`, `queries/m5/ensemble_nes.sql`) chains det2 and the mapper per detector. It packs their outputs into one row (`pack_one`, `pack_add`).
- `assign_ensemble` runs one `VideoState` per detector, with a shared random stream, in the 150/120 windows. It fuses the trackers per frame (`ensemble_reassign`, `wbf_hangarian`).
- The fusion gives the same (box, label) pairs as K_mat's `Tracker.py` on 2, 3 and 4 trackers (472 frames each; `check_m5_fusion.py`, `check_m5_fusion_kmat.py`). Only the row order of boxes that the Hungarian matching pairs at IoU 0 differs (SciPy 1.9 against the port).

**The mapper in FP16 gives NaN.** Its location head divides by the sum of sigmoid attention weights. In FP16 all weights of a box can underflow to 0; the 0/0 then spreads to all boxes through the mean over the boxes. This happened at 57786_003085 Endzone, frame 400, with det_v2l's boxes; FP32 on the CPU and CUDA gives finite values (`m5_mapper_nan.py`). NES now keeps a model in FP32 on TensorRT if `<model>.trt-fp32` exists. The M5 model directory (`/data-ssd/lukas/kaggle-nfl/m5/onnx-m5`) has it for the mapper. The cost: TensorRT FP32 takes 18.4 ms per mapper run, FP16 10.2 ms (`trt_det1_mapper.py`).

**Score** over all 120 training videos (stitched once, 52141 frames; `run_m5_ensemble.sh`, commit d5f12adcfb + bdd3962257; 3 A100s, one session per GPU per model, detectors TensorRT FP16, mapper FP32; `results/m5_ensemble_scores.txt`):

| Detectors | Score (impacts ×1000) | Unweighted | Wall time | Frames/s |
|---|---|---|---|---|
| S+M+L+XL | 0.9479 | 0.9369 | 2269 s | 23 |
| S+M+L | 0.9465 | 0.9380 | 1342 s | 39 |
| S+M | 0.9441 | 0.9393 | 825 s | 63 |
| S | 0.9396 | 0.9395 | 492 s | 106 |

- Each detector adds to the weighted score, which rewards the impact boxes 1000 times: +0.004, +0.002, +0.001.
- The unweighted score falls slightly with each detector (-0.0002 to -0.0011).
- One run per set; how much the scores vary between runs (TensorRT, thread timing) is not measured. The weighted differences are larger than the M4 differences between NES and K_mat per video set, but a second run per set would show how much of them is noise.
- With 3 GPUs, S and S+M are faster than the video rate (59.94) on file input; S+M+L is not.

![Score and throughput of the ensemble](results/m5_ensemble_scores.png)

### M5: an asynchronous inference source, and why its thread blocks (2026-12-01)

**The asynchronous source** (commits b09697ba00, e0a4c945c7): one thread per GPU model drives all its calls. Each session has its own CUDA stream. A call binds the inputs, runs the model with `disable_synchronize_execution_providers`, enqueues the copies of the outputs to pinned memory and records an event. The thread polls the events. It takes a new buffer only while fewer than THREADS buffers wait or are done (without this bound, det1 ran ahead until the unpooled memory was full). It gives the same rows as the synchronous path on 3 videos (30,087 rows) and the same score on 24 videos.

**End to end, S+M+L on 24 videos** (`stitched_24`, 11,102 frames, 3 A100s; `run_m5_ensemble.sh` with `M5_STITCHED`; score 0.9370–0.9371 in all runs):

| Inference | Wall time | Mean Run of det2 / mapper |
|---|---|---|
| synchronous, 3 threads and 3 sessions per model | 337 s | – |
| synchronous, 6 threads and 6 sessions per model | 471 s | – |
| asynchronous, 3 calls per model | 413 s | 16–22 ms / 26 ms |
| asynchronous, 6 calls per model | 449 s | – |
| asynchronous, 3 calls, 128 instead of 64 CPUs | 428 s | – |
| asynchronous, 3 calls, one launching thread per GPU (`NES_INFERENCE_DEVICE_LOCK=1`) | 493 s | 10–13 ms / 17 ms |

Isolated, Run returns after 3.7 ms (det2 v2s) and 4.9 ms (mapper). In NES it took 4–5 times as long, also with twice the CPUs.

**Why the thread blocks.** Stack samples of the asynchronous threads during a run (gdb, 12 samples) show:
- In 35% of the samples, the thread waits for a write lock in `libcuda` inside `cuFuncSetAttribute`. TensorRT calls it during each enqueue, in all seven models.
- In others, the thread waits for the read lock of the same lock inside `cuLaunchKernel`.

The lock belongs to the GPU's CUDA context, not to the process (`m5_launch_contention.py`, `results/m5_launch_contention.txt`):
- det2 with one session on each of 3 GPUs: 3.7 ms per Run, the same as one session alone.
- 3 sessions on one GPU: 12.2 ms. 3 sessions on each of 3 GPUs: 13.5 ms.
- The mapper's throughput on one GPU falls when more sessions launch on it (154 calls/s with 2, 109 with 7).

In the M5 query, seven models (det1, three det2, three mappers in the three chains) have a session on each GPU, so seven threads launch on each GPU.

![Mapper throughput on one GPU against the sessions that launch on it](results/m5_launch_contention.png)

**What helps and what does not:**
- **One launching thread per GPU** (a mutex per GPU around the asynchronous Run, commit f495ac71fa, off by default): Run takes 10–13 ms (det2) and 17 ms (mapper) instead of 16–26 ms. The threads now wait for the mutex instead, and the run takes 493 s. The holder of the mutex spends its time in TensorRT's own code and in `cuLaunchKernel` (10 stack samples). The enqueue itself is host-bound: about 90 ms of launch work per frame for the seven models, so about 30 ms per GPU. This matches the 33 frames/s of the synchronous run. The pipeline is limited by kernel launches, not by the GPUs (about 48% busy).
- **CUDA graphs** (`trt_cuda_graph_enable`): a replay is one launch. Isolated, the mapper reaches 188 calls/s with 7 sessions on one GPU, and its throughput does not fall. ONNX Runtime 1.22 gives correct outputs only for the input shape of a session's first graph, so each box count of the mapper needs its own session (about 420 MiB each). With one session per box count, the outputs are identical to the runs without graphs (`m5_mapper_graphs.py`). In NES the prototype (commit 1ca1d0270e, reverted in 66c74795fc) failed:
  1. ONNX Runtime captures at a session's first run, unless the run has `gpu_graph_id` -1.
  2. The TensorRT provider creates an execution context for each thread at its first run of a session; that run must not be a capture.
  3. ONNX Runtime captures in CUDA's global mode. Thread-local capture mode on the other threads stops their calls from failing, but session creations and destructions on the same GPU still invalidate the captures (CUDA error 901). A lock that keeps captures apart from session creations made the run wait for the creations (6% of the output after 12 minutes).

Graphs would work in NES only if all sessions and graphs exist before the first frame (for example, one mapper session per box count from 1 to 30 on each GPU, about 12.6 GB per GPU) and no session is created or replaced during the query.

### M5: why a launch takes longer in NES than in isolation (2026-12-01)

Even with one launching thread per GPU (`NES_INFERENCE_DEVICE_LOCK=1`), Run took 10–13 ms (det2) and 17 ms (mapper) in NES, against 3.7 ms and 4.9 ms isolated. perf (`perf record` and `perf stat` on the asynchronous threads) shows that this time is spent on the CPU, not waiting: about 2 s of Run per second over the 7 threads, and about the same in CPU samples inside Run.

Four causes, each measured in isolation with `m5_launch_contention.py`:

1. **det2 frees GPU memory in every run.** With the host shape tensor hw, TensorRT allocates 512 bytes (`cuMemAlloc`) and frees them (`cuMemFree`) in each enqueue (gdb breakpoints). `cuMemFree` waits until all work on the GPU is done, including the kernels of other sessions. With one thread and 3 det2 v2s sessions on one GPU, Run takes 20.1 ms; with the sessions on 3 GPUs, 3.9 ms. The mapper does not allocate per run (6.7 ms with 3 sessions on one GPU). `m5_det2_grid.py` replaces hw by two inputs gh and gw, whose lengths are h/64 and w/64 (hw is a multiple of 64). Then Run takes 2.4 ms with 3 sessions on one GPU. The outputs agree with the original within FP16 noise (`check_m5_det2_grid.py`, `results/det2_grid_check.txt`). `gen_m4_test.py` uses these detectors with `M5_DET2_GRID=1`.
2. **A changed input shape costs CPU time in TensorRT.** The mapper with a box count that changes at every call: 12.7 ms per Run instead of 4.9 ms. In NES, the box count of a mapper session changes in 68% of the runs (3 sessions per mapper). The grid detectors get the same cost: their input shapes change in about 38% of the runs. With hw, det2 did not get this cost (3.7 ms with changing hw values).
3. **A thread that sleeps between runs launches more slowly.** det2 v2s, one thread: 3.7 ms when it waits for the GPU by spinning (`cudaStreamSynchronize`), 5.6 ms when it polls with sleeps. Spin loops on all CPUs do not change this, so idle virtual CPUs (KVM without a cpuidle driver) are not the cause. The asynchronous threads in NES ran at 1.3 GHz effective (cycles per CPU time) at IPC 1.0, the isolated test at 1.9 GHz.
4. **Threads that launch on the same GPU block each other** (previous section).

More idle sessions on a GPU do not slow a launch (0, 6 or 20 idle det2 sessions: 3.8 ms). One thread that launches on three GPUs in turn is as fast as one thread per GPU (3.9 ms).

**End to end, S+M+L on 24 videos** (asynchronous, 3 calls per model):

| Variant | Wall time | Score | Mean Run det1 / det2 / mapper |
|---|---|---|---|
| as before | 413 s | 0.9370 | 11 / 16–22 / 26 ms |
| 45 mapper sessions (mapper shape changes 7600 → 150) | 641 s | 0.9371 | 13 / 17–25 / 21–24 ms |
| grid detectors | 546 s | 0.9334 | 9 / 11–17 / 23 ms |
| grid detectors, 24 sessions per detector, 45 per mapper, mutex per GPU | out of GPU memory after about 1,000 frames | – | 4.4 / 6–10 / 13–15 ms |

- Each fix removes its cost, but the variants are slower end to end. More sessions means that many sessions are created during the run.
- A det2 session keeps its own activation memory (about 1.6 GB at 1600×2880), so a session per input shape does not fit into 40 GB.
- With the grid detectors, the score is 0.0036 lower. The engines differ (FP16), and one run per variant does not show how much of this is noise.
- In the last run, before it ran out of memory, the cleanest launch times were still about twice the isolated times (det2 6–10 ms against 3.7 ms, mapper 13–15 ms against 4.9 ms). Cause 3 explains part of this. The rest is not explained.

ONNX Runtime keeps one TensorRT execution context per session, and with it its own weights and activation memory. A context per input shape that shares the engine's weights and one activation buffer would remove causes 1, 2 and 4 without the memory cost. That needs the TensorRT API directly (an own backend), not ONNX Runtime's TensorRT provider.

### M5: a direct TensorRT backend (2026-12-02)

**The backend** (commits 1480252c86, bf054afa22; `NES_INFERENCE_TENSORRT=1`): a GPU model with an engine file `<model>.onnx.plan` runs on TensorRT without ONNX Runtime, in the asynchronous inference source.
- `m5_build_trt_plans.py` builds the engines with TensorRT 10.9 (Python), with the profiles of `<model>.trt-profiles`, FP16 except for models with `<model>.trt-fp32` (the mapper). NES loads `libnvinfer.so.10` with dlopen; the TensorRT headers are in `nes-inference/runtime/thirdparty/tensorrt`.
- NES deserializes one engine per GPU. Each call slot (THREADS of them, spread over the GPUs) has a stream, an event, activation memory and input and output buffers.
- A slot keeps one execution context per input shape. A context shares the engine's weights and the slot's activation memory, and gets its shape once. So no context plans again, and no run frees memory (det2 runs the grid version of `m5_det2_grid.py`; an engine with a host shape tensor is refused).
- With `NES_TENSORRT_CUDA_GRAPH=1`, a context's second run captures the enqueue in a CUDA graph (thread-local capture mode), and later runs replay it with one launch. A graph is captured again when a buffer of its slot moves. On 3 videos, the rows are identical with and without graphs (29,989 rows).

**Launch times in NES** (mean per call, 24 videos):

| Backend | det1 enqueue | det2 S / M / L enqueue | mapper enqueue |
|---|---|---|---|
| ONNX Runtime, per-GPU mutex (time in Run) | 4.4 ms | 10 / 12 / 13 ms | 17 ms |
| TensorRT direct, per-GPU mutex | 3.7 ms | 4.3 / 5.3 / 7.0 ms | 7.0 ms |
| TensorRT direct with CUDA graphs | 0.1 ms | 0.6–1.0 ms | 0.4 ms |

With graphs, the per-GPU mutex no longer helps (293 s without, 297 s with).

**Throughput**, S+M+L on 24 videos (11,102 frames), 3 call slots per model (`results/m5_ensemble_scores.txt`, `trace_rate.py`):

| Backend | Wall time | Frames/s after the warm-up (25 s windows) | Score |
|---|---|---|---|
| ONNX Runtime, synchronous, 3 threads | 337 s | – | 0.9371 |
| ONNX Runtime, asynchronous | 413 s | 33–41 | 0.9370 |
| TensorRT direct, per-GPU mutex | 328 s | 41–53 | 0.9483 |
| TensorRT direct with CUDA graphs | 293 s | 42–67, mostly 56–67 | 0.9483 |

![Frames per second over the run for the GPU backends](results/m5_backend_rate.png)

- With graphs, the pipeline reaches about the video rate (59.94) in most windows. All backends dip in the same windows (75–100 s, 175–200 s); this depends on the input.
- The first ~50 s run at 2–16 frames/s in all backends (start of the query, the first contexts and captures). On 24 videos this warm-up is a large part of the wall time.
- 6 call slots per model are slower (337 s with graphs): each call waits longer at the same throughput. The GPUs are 57–63% busy (nvidia-smi).
- The direct engines give a higher score than ONNX Runtime's (0.9483 against 0.9370, with the same grid detectors 0.9334 on ONNX Runtime). The engines differ: ONNX Runtime optimizes the graph before TensorRT and its engines are separate builds. One run per backend; the cause is not known. A run on all 120 videos would show whether the difference stays.
- GPU memory: at most 15 GB per GPU (det2 needs about 1.6 GB of activation memory per slot).

### M5: one launch thread for all models (2026-12-02)

**Change** (commit dbf65345a2; the thread name comes with the commit of this entry): the seven asynchronous inference sources no longer have a thread each. Each source is a step that does not wait, and one process-wide thread (`InferenceLaunch`) runs the steps in turn. `NES_INFERENCE_LAUNCH_THREADS=per-model` gives each source its own thread again (same code).

**Measurement**: S+M+L, TensorRT direct with CUDA graphs, 24 videos (`run_m5_ensemble.sh`, `M5_STITCHED=stitched_24`, `NES_INFERENCE_TENSORRT=1 NES_TENSORRT_CUDA_GRAPH=1 M5_DET2_GRID=1`):

| Launch threads | Wall time | Score |
|---|---|---|
| one per model (7) | 293 s | 0.9483 |
| one shared | 315 s, 309 s, 312 s | 0.9482–0.9483 |

- Same rows (208,773). The shared thread is as fast in most 25 s windows (59–69 frames/s). It is slower only where all runs dip: 75–100 s (15 against 27 frames/s) and 175–200 s (28 against 42).
- perf of the launch thread in 75–100 s: 70% of its time is in `contextFor`, i.e. TensorRT creating an execution context for an input shape that the slot has not seen. With one thread per model, only that model waits. With the shared thread, all seven wait.
- Per run: det2 creates about 240 contexts and 570 graph captures per model size, the mapper about 87 contexts and 140 captures (each shape once per slot, 3 slots). det1 has 3 of each.
- In the same window, the H.264 decoder thread runs at 100% CPU.

### M5: the launch thread over a long run, and a ladder of det2 sizes (2026-12-02)

**Long run** (commit 62f787f834, all 120 videos, 52,141 frames, one shared launch thread, graphs, `M5_PREFIX=all1_launch_shared_62f787f834_`; `trt_events.py`, `sample_launch.sh`): 1083 s, score 0.9516.

![Launch thread over the run](results/m5_launch_timeline.png)

- The setup of new shapes is a one-time cost. 1001 contexts in total: 696 in the first 2 minutes, 977 in the first 4, none after 8. det2 has 246 contexts per model here and 241–245 on 24 videos.
- The mappers are the larger part: 261 contexts of 131 ms (34 s). The detectors: 737 contexts of 17 ms (13 s). First runs, captures and buffer growth add 25 s, of which 8 s are graphs captured again because a buffer of the slot grew.
- In the steady state the thread uses 60–65% of a core. In the perf sample at 660 s, 72% of its samples are `memmove`: about 54% copy the outputs from pinned memory into the NES buffer (`writeVarSized`), about 18% copy the frame into pinned memory (`trySubmit`).

**Ladder** (commit ed589653ab, `M5_DET2_LADDER=1`, 24 videos, shared thread, one run): det2's height is one of 11 fixed sizes.

| | Exact sizes | Ladder |
|---|---|---|
| det2 shapes / contexts | 83 / 737 (120 videos) | 10 / 90 |
| det1 start to mapper end | 277–282 s | 265 s |
| Score | 0.9482–0.9483 | 0.9417 |

- The wall time of the ladder run (452 s) includes 141 s for 17 Codon compiles, because the UDF module had changed. The other runs loaded the UDFs from the cache.
- The ladder does not remove the dip at 75–100 s: 16 frames/s, with 14 s of mapper contexts in that window.
- The score is 0.0066 lower.

### M5: the GPU writes large outputs directly into NES buffers (2026-12-02)

**Change** (commit c588e34f2e): outputs of at least 1 MiB go from the GPU into a tuple buffer in pinned memory, which the source attaches to the row. `NES_INFERENCE_PINNED_BYTES=0` gives the copy as before. Smaller outputs are copied.

**Measurement** (24 videos, S+M+L, one shared launch thread, graphs, same build, one run per mode; `M5_PREFIX=e2e24_out_direct_` and `e2e24_out_copy_`, thread samples in `/data-ssd/lukas/kaggle-nfl/m5/output-{direct,copy}-24`):

| | Direct | Copy |
|---|---|---|
| Wall time | 307 s | 315 s |
| Launch thread, 125-150 s (68 frames/s in both) | 59% of a core | 72% |
| Launch thread, 225-250 s (60 and 58 frames/s) | 47% | 62% |
| Score | 0.9482 | 0.9483 |

- The result rows are identical (24 videos, and 29,988 rows on the small input).
- The wall times are inside the spread of earlier runs with the copy (309-315 s), so this is no proven speedup.
- The thread saves 13-15 points of a core. The perf sample of the long run had suggested about 32 (54% of 60%). The outputs below 1 MiB are still copied: 32% of det2's outputs, half of det1's, and all of the mapper's. How much of the gap they explain is not measured.
- The dip at 75-100 s stays (15 frames/s in both): the thread is at 97-98%, with setup of new shapes for 77-83% of the time.
- The input side is unchanged: the emit before the sink writes the frame into unpinned memory, and the launch thread copies it into pinned memory.

### M5: the GPU reads frames directly from the buffers of the pipeline in front (2026-12-02)

**Change** (commit a26fe32115): the emit in front of an `Inference` sink writes values of at least 1 MiB into the pinned pool of the model, and the GPU reads them there. The launch thread no longer copies the frames.

**Measurement** (24 videos, S+M+L, one shared launch thread, graphs, one run each; `M5_PREFIX=e2e24_in_direct_`, thread samples in `/data-ssd/lukas/kaggle-nfl/m5/input-direct-24`; the first two columns are the runs of the section above, on commit c588e34f2e):

| | Both copied | Outputs direct | Outputs and frames direct |
|---|---|---|---|
| Launch thread, 125-150 s (68-69 frames/s) | 72% of a core | 59% | 37% |
| Launch thread, 225-250 s (57-60 frames/s) | 62% | 47% | 28% |
| Launch thread, CPU time of the whole run | 189 s | 157 s | 123 s |
| Wall time | 315 s | 307 s | 311 s |
| Score | 0.9483 | 0.9482 | 0.9483 |

- The result rows are identical (208,773), also on the small input (29,988).
- 11,098-11,102 of 11,102 frames per model are read directly. Small inputs (box lists, sizes) are still copied.
- The wall time does not change: in the steady state the launch thread was not the limit.
- The dip at 75-100 s stays (14 frames/s, thread at 93%, 85% of the time in setup of new shapes).

### M5: what the GPUs do in the steady state (Nsight Systems, 2026-12-02)

**Setup** (commit a26fe32115 of the inference code, all 120 videos, one shared launch thread, graphs, `M5_PREFIX=nsys_all1_`): Nsight Systems 2026.5.2 from NVIDIA's redistributable archive, unpacked in `/data-ssd/lukas/nsight/nsys-2026.5.2`. `nsys_capture.sh` recorded 15 s at 300, 600 and 840 s: the CUDA graph runs and copies, and the hardware counters of all GPUs. Reports in `/data-ssd/lukas/kaggle-nfl/m5/nsys/all1`; `nsys_gpu.py` (counters, overlap), `m5_isolated.py` (each model alone on one GPU), `plot_m5_gpu_budget.py`. The run took 1079 s (1083 s without the profiler).

![GPU time per frame](results/m5_gpu_budget.png)

- **After 300 s, the run averages 53.8 frames/s.** The video rate of 59.94 is not reached on average, although no contexts are created any more. The rate follows the input size of det2: 79, 58 and 39 frames/s at 0.8, 1.5 and 2.8 megapixels.
- **The GPUs are never idle**, and 5 to 7 calls run on each at the same time in 83-87% of the time. The compute units have work 97-99% of the time (SMs Active).
- **The models' own GPU time explains the rate.** Alone on a GPU (3 streams): det1 3.9 ms, mapper 4.7-5.4 ms (10-30 boxes), det2 S / M / L about 0.4 + 3.9, 0.8 + 5.8 and 1.6 + 8.7 ms per megapixel. The sum per frame is 7-8% below the measured time in all three captures. So there is little left to gain in scheduling.
- **All GPUs run at their power limit** (250 W, also the maximum) in every sample after the setup. The clock is 1080-1210 MHz instead of 1410.
- DRAM (18-24% read, 19-21% write), PCIe (19-21% to the GPU, 4-5% back) and the matrix units (Tensor Active 19-23%) are not full.
- The elapsed time of a call in the pipeline (21-77 ms) is no measure of its cost: the calls on a GPU share it. det1, with the same work for every frame, takes 22 to 44 ms.
- **The mapper's share is 20-41%** of the GPU time, and does not depend on the det2 size. About half of its convolutions (183 of 355) depend only on the frame and the helmet size, which are the same for the three mapper calls of a frame. The GPU time of that part is not measured.
- For 60 frames/s on three GPUs, a frame may take 50 ms. With the measured 7% on top, det2 may then have 1.4 megapixels on average.

### M5: the mapper in two models, so that its image part runs once per frame (2026-12-02)

The ensemble calls the mapper three times per frame, with the same frame and helmet size but other boxes. `m5_mapper_split.py` cuts the ONNX model where the boxes come in: `shared.onnx` (frame, helmet size; 183 convolutions) and `head.onnx` (frame, boxes, helmet size and two tensors of the shared part, 1×128×224×2 and 1×16×128×224, 2.1 MB together; 172 convolutions). Both as FP32 TensorRT engines in `/data-ssd/lukas/kaggle-nfl/m5/onnx-mapper-split`. `m5_mapper_split_check.py` compares them with the full engine on one A100 (3 streams, 20 boxes, two rounds):

| Per frame | GPU time |
|---|---|
| Three calls of the full mapper (now) | 16.3 ms |
| One call of the shared part and three of the head | 8.9-9.0 ms |
| Alone: full / shared / head, one call | 4.6-4.8 / 2.9-3.0 / 2.2-2.4 ms |

- It saves 7.3-7.5 ms per frame (45-46% of the mappers).
- The outputs on the 240 evaluation frames are not bit-identical, but close: the largest difference is 1e-4 for the location (values up to 1.8), 8e-4 for the similarity (up to 1) and 2e-4 for the team vector (up to 0.3). The effect on the submission and the score is not measured.
- Estimate for the pipeline: it needs 55.8 ms of GPU time per frame on average after the setup (53.8 frames/s on three GPUs). 7.4 ms less, with the 7% that the pipeline needs on top, gives about 48 ms, so about 63 frames/s on average. Phases with a large det2 input stay slower (39 to about 43 frames/s at 2.8 megapixels). Not measured in NES.
- In this measurement the tensors between the parts stay on the GPU. As two NES model operators, they would go through the host: about 2 MB back once and to the GPU three times per frame.

### M5: the split mapper in NES (2026-12-02)

`M5_MAPPER_SPLIT=1` (commit fc7d8f0355): the model `mapper_shared` runs once per frame, and the three mapper calls use the head. Its two outputs go through NES buffers. All 120 videos, one shared launch thread, graphs, three A100s (`M5_PREFIX=all1_split_`), against the run with the full mapper and both host copies removed (`nsys_all1_`, recorded with Nsight, which did not slow it down):

| | Full mapper | Split mapper |
|---|---|---|
| Frames/s from frame 15,000 to the end (setup done) | 54.1 | 61.0 |
| Range over blocks of 4,000 frames from frame 12,000 | 45-62 | 49-72 |
| Wall time | 1079 s | 955 s |
| Score | 0.9516 | 0.9512 |
| Score, small input (3 videos) | 0.9878-0.9879 | 0.9877 |

![Frames per second](results/m5_split_rate.png)

- On the same frames, the split is 10-16% faster in every block. The estimate from the isolated models was 63 frames/s on average.
- The average is just above the video rate (59.94), but long scenes with large det2 inputs stay below it. If the frames from 15,000 on arrived at 59.94 frames/s, the pipeline would fall behind by up to 22 s (about 1,300 frames, 3.7 GB of pixels) and be 7.5 s behind at the end. With the full mapper, it would be up to 74 s behind and not recover. Computed from the measured completion times (a live source gives no frames ahead of time), no live test.
- The score is 0.0004 lower. Two runs with the full mapper both give 0.9516, so this may be an effect of the split's small differences in the outputs. One run only.
- The launch thread uses 28% of a core between 300 and 900 s.

### M5: a limit for det2's input size (2026-12-02)

`M5_DET2_MAX_PIXELS=N` (`stage2_hw_max`): a frame whose helmets are so small that det2 would get more than N pixels is zoomed less; all other frames keep their size. Split mapper, one shared launch thread, graphs, three A100s, one run each (`m5_cap_compare.py`; `e2e24_cap*`, `all1_split_`, `all1_split_cap3_`).

| | No limit | 4 megapixels | 3 megapixels |
|---|---|---|---|
| 24 videos: score | 0.9479 | 0.9422 | 0.9414 |
| 24 videos: second half / slowest 500 frames of it | 59.7 / 20.6 frames/s | 69.3 / 41.1 | 72.4 / 46.1 |
| 120 videos: score | 0.9512 | – | 0.9437 |
| 120 videos: frames/s from frame 15,000 | 61.0 | – | 67.0 |
| 120 videos: largest backlog of a live source at 59.94 frames/s (computed) | 22.1 s | – | 3.7 s (220 frames), 0 at the end |
| 120 videos: labelled helmets found / with the right label (mean of the videos) | 98.4% / 93.1% | – | 98.2% / 92.8% |

- With 3 megapixels, the pipeline keeps up with a live source with a buffer of about 4 s. The slowest scenes still run below 60 frames/s.
- The price is 0.0075 of the score. It comes from Sideline videos with small helmets: 8 of 120 videos lose more than 1 percentage point of the right labels, the worst 9 points (57594_000923, 95% to 87%). On the 3-video input, 2 megapixels gave 0.8433 instead of 0.9877.
- For comparison, the ensemble without its largest detector (S+M) scored 0.0024 below S+M+L in the earlier runs on ONNX Runtime (0.9441 and 0.9465, `results/m5_ensemble_scores.txt`). By the isolated times, the L detector is 47% of det2's cost per megapixel, and its mapper call goes away as well. Estimate for S+M with the split mapper: about 100 frames/s at the mean input size, and 60 frames/s up to about 3.6 megapixels. Not run on the current backend.

### M5: the ensemble with two detectors, faster than the video (2026-12-02)

S+M (`run_m5_ensemble.sh v2s,v2m`) with the split mapper, all 120 videos, no limit for det2's input, one shared launch thread, graphs, three A100s (`M5_PREFIX=all1_split_`, commit 0c338aed2e), against S+M+L:

| | S+M+L | S+M+L, 3 megapixels | S+M |
|---|---|---|---|
| Frames/s from frame 15,000 | 61.0 | 67.0 | 97.8 |
| Range over blocks of 2,000 frames | 50-81 | not computed | 83-120 |
| Slowest 500 frames in the second half | 25.6 | 41.3 | 45.2 |
| Largest live backlog at 59.94 frames/s from frame 15,000 (computed) | 22.1 s | 3.7 s | 2.8 s (165 frames), 0 at the end |
| The same from frame 0, with the setup | 41.1 s | not computed | 20.2 s, 0 at the end |
| Wall time | 955 s | 884 s | 637 s |
| Score (impacts weigh more) | 0.9512 | 0.9437 | 0.9443 |
| Score, all helmets equal | 0.9383 | 0.9350 | 0.9389 |
| Helmets with the right label, mean of the videos | 93.1% | 92.8% | 93.2% |

- **Lukas chose S+M (2026-12-02)** to show that NES supports the ensemble above the video rate.
- The score loses 0.0069, more than the 0.0024 of the earlier runs on ONNX Runtime. The unweighted score and the labels do not get worse, so the loss is in the few impact helmets, which weigh more in the score.
- The GPUs are still full (99%), because the run reads the file as fast as it can.
- With the setup of the first minutes, a live source falls up to 20 s behind at the start and is caught up later.

### M5: the GPU inference without options (2026-12-02)

The measurements settled the options, so NES has one GPU path (commits 5745c1ce03, e4b8b3e60e, b6a80078cc): TensorRT with CUDA graphs, one launch thread, pinned inputs and outputs. ONNX Runtime and all `NES_ONNXRUNTIME_*`, `NES_TENSORRT_*` and `NES_INFERENCE_*` variables are gone, also the traces that `trt_events.py`, `trace_rate.py`, `plot_inference_trace.py` and the rate plots read. These scripts still read the recorded runs; commit f0f65c32c4 is the last one that can record new ones. The same holds for the switches of the query generator (`M4_SET_*`, `M5_DET2_GRID`, `M5_MAPPER_SPLIT`, `M5_DET2_LADDER`, `M5_DET2_MAX_PIXELS`) and `run_m4_gpu_trace.sh`.

NES now builds the engine of an `.onnx` file itself, with the options `PRECISION` and `SHAPES` of `CREATE MODEL`, and keeps it in `~/.cache/nes/tensorrt-engine`. `run_m5_ensemble.sh NAME [MODELS] [INPUT]` runs the ensemble, its results are in `/data-ssd/lukas/kaggle-nfl/m5/results/runs.txt`.

S+M, all 120 videos, three A100s:

| | Before the cleanup | The same `.plan` files | Engines built by NES |
|---|---|---|---|
| Wall time | 637 s | 626 s | 627 s |
| Score, impacts weighted / all helmets equal | 0.9443 / 0.9389 | 0.9440 / 0.9389 | 0.9441 / 0.9393 |
| Rows | 1,025,402 | identical | 1,025,598, 13% of the rows differ |

- **The score depends on the order of the rows:** identical rows give 0.9443 and 0.9440. Differences of about 0.0003 between runs are therefore noise, also the 0.0004 of the split mapper.
- The engines that NES built differ from the former ones: TensorRT measures the kernels in each build and can choose others.
- NES built them one after the other: det1 448 s, det2 S 416 s, det2 M 479 s, the shared part of the mapper 114 s and its head 114 s.
