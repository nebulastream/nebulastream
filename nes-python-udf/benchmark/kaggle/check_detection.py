# /// script
# requires-python = "==3.9.*"
# dependencies = ["tensorflow-cpu==2.10.1", "numpy==1.23.5", "pyyaml", "tensorflow-addons==0.19.0"]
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

"""Milestone M2: udfs/kaggle_detection.py in CPython against TensorFlow.
1. Soft-NMS against tf.image.non_max_suppression_with_scores on synthetic boxes (clusters of overlapping boxes, ties).
2. The box decoding of det2 against get_box_tlbr_from_offsetimg on random offsets.
4. The bicubic resize of stage 2 against tf.image.resize.
3. On the frames that export_models.py recorded: stage2_hw and map_size against the values of the notebook's code, and
   stage2_boxes against soft_nms_layer of model_detection.py with the scaling of detector2stage_ensemble_batch.
Usage: uv run check_detection.py TF_REFERENCE.npz"""

import os
import sys

import numpy as np
import tensorflow as tf

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_detection as kd  # noqa: E402

failures = 0


def report(label, ok, detail=""):
    global failures
    failures += 0 if ok else 1
    if not ok:
        print(f"MISMATCH {label} {detail}")


# ----- 1. synthetic -----
rng = np.random.default_rng(7)
ulp_cases = 0
for case in range(300):
    n = int(rng.integers(0, 400))
    centers = rng.uniform(0, 600, size=(max(1, n // 8), 2))
    pick = rng.integers(0, len(centers), size=n)
    tl = centers[pick] + rng.normal(0, 4, size=(n, 2))
    hw = rng.uniform(5, 40, size=(n, 2))
    boxes = np.concatenate([tl, tl + hw], axis=1).astype(np.float32)
    if case % 3 == 0:
        boxes[:, [0, 2]] = boxes[:, [2, 0]]  # corners in the other order
    scores = rng.uniform(0, 1, size=n).astype(np.float32)
    if case % 4 == 0:
        scores = np.round(scores * 8) / 8  # ties
        scores = scores.astype(np.float32)
    threshold, max_out = (0.10, 30) if case % 2 == 0 else (0.08, 30 if case % 5 else 300)
    keep = scores > np.float32(threshold)
    idx, sel = tf.image.non_max_suppression_with_scores(boxes[keep], scores[keep], max_out, iou_threshold=0.70,
                                                        score_threshold=threshold, soft_nms_sigma=0.5)
    tf_boxes, tf_scores = boxes[keep][idx.numpy()], sel.numpy()
    my_boxes, my_scores = kd.soft_nms(boxes, scores, threshold, max_out)
    same_boxes = tf_boxes.shape == my_boxes.shape and np.array_equal(tf_boxes, my_boxes)
    # TensorFlow's exp (Eigen) and the correctly rounded exp can differ by 1 float32 ulp in a decayed score.
    ulps = int(np.max(np.abs(tf_scores.view(np.int32) - my_scores.view(np.int32)))) if same_boxes and len(tf_scores) else 0
    ulp_cases += 1 if same_boxes and ulps == 1 else 0
    report(f"synthetic {case}", same_boxes and ulps <= 1, f"n={n}: {len(tf_scores)} vs {len(my_scores)} boxes, {ulps} ulps")
print(f"synthetic soft-NMS: 300 cases, {failures} mismatches, {ulp_cases} with a score 1 ulp off")

sys.path.insert(0, "/data-ssd/lukas/kaggle-nfl/weights")
from model.model_detection import flatten_and_concat_with_box, get_box_tlbr_from_offsetimg, soft_nms_layer  # noqa: E402

# ----- 2. box decoding of det2 against model_detection.py, on random offset maps -----
for h, w in [(832, 1472), (512, 896), (448, 832), (256, 448), (64, 128)]:
    offsets = (rng.uniform(0, 1, size=(1, h // 2, w // 2, 4)) * 50).astype(np.float32)
    centers = rng.uniform(0, 1, size=(1, h // 2, w // 2, 1)).astype(np.float32)
    tf_boxes = flatten_and_concat_with_box([get_box_tlbr_from_offsetimg(tf.constant(offsets), 2 * (h // 2), 2 * (w // 2))])
    hw = np.array([h, w], np.int32)
    my_boxes, my_scores = kd.decode_boxes(offsets.tobytes(), centers.tobytes(), hw.tobytes())
    report(f"decode {h}x{w}", np.array_equal(tf_boxes.numpy()[0], my_boxes) and np.array_equal(centers.reshape(-1), my_scores))
print(f"box decoding: {failures} mismatches")

# ----- 3. recorded frames -----

reference = np.load(sys.argv[1])
frames = sorted({int(k.split("_")[0][1:]) for k in reference.files if k.endswith("_frame")})
for frame in frames:
    f = f"f{frame}"
    b1, s1 = reference[f"{f}_det1_boxes"], reference[f"{f}_det1_scores"]
    hw = np.frombuffer(kd.stage2_hw(b1.tobytes(), s1.tobytes()), dtype=np.int32)
    report(f"frame {frame} hw", np.array_equal(hw, reference[f"{f}_hw"]), f"{hw} vs {reference[f'{f}_hw']}")
    size = np.frombuffer(kd.map_size(b1.tobytes(), s1.tobytes()), dtype=np.float32)
    report(f"frame {frame} size", size[0] == reference[f"{f}_size"][0, 0], f"{size[0]!r} vs {reference[f'{f}_size'][0, 0]!r}")
    b2, s2 = reference[f"{f}_det2_boxes"], reference[f"{f}_det2_scores"]
    ref_hw = reference[f"{f}_hw"]
    box, score = soft_nms_layer([tf.constant(b2), tf.constant(s2)], score_threshold=0.08, max_output_size=30)
    box = box * tf.cast(tf.stack([[720 / ref_hw[0], 1280 / ref_hw[1], 720 / ref_hw[0], 1280 / ref_hw[1]]]), tf.float32)
    box = tf.clip_by_value(box, tf.constant([0., 0., 0., 0.]), tf.constant([720., 1280., 720., 1280.])).numpy()
    helmets = np.frombuffer(kd.helmets_from_boxes(b2.reshape(-1, 4), s2.reshape(-1), ref_hw), dtype=np.float32).reshape(-1, 5)
    # Every helmet must be a TensorFlow box with its score; the clean-up removes boxes only. The notebook's bottom and right
    # are top + height and left + width, in float32.
    tlbr = box.copy()
    tlbr[:, 2:4] = box[:, 0:2] + (box[:, 2:4] - box[:, 0:2])
    found = all(any(np.array_equal(h[:4], b) and h[4] == s for b, s in zip(tlbr, score.numpy())) for h in helmets)
    report(f"frame {frame} boxes", found and len(helmets) <= len(box), f"{len(helmets)} helmets of {len(box)} boxes")
    print(f"frame {frame}: hw {hw.tolist()}, size {size[0]:.6f}, {len(helmets)} helmets of {len(box)} boxes")
# ----- 4. the bicubic resize of stage 2 against tf.image.resize, on a recorded frame (CPython: slow) -----
frame = reference[f"f{frames[0]}_frame"]
for h, w in [(832, 1472), (448, 832), (256, 448), (1088, 1920)]:
    expected = tf.image.resize(tf.cast(frame, tf.float32) / 255.0, (h, w), method="bicubic").numpy().reshape(-1)
    actual = np.frombuffer(kd.resize_bicubic(frame.tobytes(), np.array([h, w], np.int32).tobytes()), dtype=np.float32)
    differ = int(np.sum(expected != actual))
    report(f"resize {h}x{w}", differ == 0, f"{differ} values differ, max {np.abs(expected - actual).max()}")
    print(f"resize {h}x{w}: {differ} of {expected.size} values differ")
print("failures:", failures)
sys.exit(1 if failures else 0)
