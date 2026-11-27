# /// script
# requires-python = "==3.9.*"
# dependencies = ["tensorflow-cpu==2.10.1", "numpy==1.23.5", "pandas==1.3.5", "scipy==1.9.3", "opencv-python-headless==4.6.0.66", "matplotlib==3.5.3", "pyyaml", "absl-py", "tensorflow-addons==0.19.0", "tqdm", "tf2onnx==1.13.0", "onnx==1.12.0", "protobuf==3.19.6"]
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

"""Milestone M2: exports K_mat's models (single-model mode) to ONNX, for MODEL_INFERENCE in NES, and records TensorFlow's
outputs on sample frames for check_models.py. The models are built and loaded as in NFL_Predictor.load_model. Each ONNX
model takes the decoded frame as NES's Video source gives it (uint8 RGB, 720×1280), and does the /255 and the resize of
the notebook inside, so that the NES query needs no conversion:

- det1.onnx: frame → boxes [1, 225280, 4], scores [1, 225280, 1]; stage 1 at 704×1280, before soft-NMS.
- det2.onnx: image (float32 [1, h·w·3], the frame resized to the zoom of the helmet size), hw (int32 [2], multiples of
  64) → offsets [1, h/2, w/2, 4], centers [1, h/2, w/2, 1]; stage 2 (det_v2s) without the bicubic resize and without
  the box decoding (return_heatmap=True). udfs/kaggle_detection.py does both, equal to TensorFlow in every value:
  OpenVINO's cubic Resize differs from TensorFlow's (up to 0.007 of 1 at the border), and OpenVINO fails on the ONNX form
  of tf.linspace with a dynamic length. NES allows one dynamic dimension per input, so the image is flat.
- mapper (SavedModel directory): frame, boxes (float32 [1, N, 4], top/left/bottom/right in frame pixels), helmet_size
  (float32 [1, 1], the mean
  helmet size / sqrt(720·1280)) → location [1, N, 2], simmat [1, N, N], teamvec [1, N, 128] (map and team model).
  OpenVINO's ONNX frontend does not support the Resize mode that tf2onnx makes of CropAndResize; its TensorFlow frontend
  does (but not ResizeBicubic, so det2 stays ONNX). All three models are written in both formats.
EXPORT_ONLY=det2,... limits the export to these models.

Usage: uv run export_models.py OUT_DIR [GAME_PLAY VIEW FRAME...]"""

import os
import sys

import cv2
import numpy as np

from kmat_loader import KAGGLE, load_notebook

out_dir = sys.argv[1]
game_play, view = (sys.argv[2], sys.argv[3]) if len(sys.argv) > 3 else ("57583_000082", "Endzone")
sample_frames = [int(f) for f in sys.argv[4:]] or [1, 120, 240, 360, 470]
os.makedirs(out_dir, exist_ok=True)

nb = load_notebook()
tf = nb.tf
weights = f"{KAGGLE}/weights/model/weights"

# ----- the models, as NFL_Predictor.load_model builds them (input_shape 512×896, output_shape 128×224) -----
train_map_model, map_model, _, _, _ = nb.build_model_map((None, None, 3), minimum_stride=512 // 128, is_train=False,
                                                         backbone="effv2s", from_scratch=True)
train_map_model.load_weights(f"{weights}/map/final_weights.h5")
det_model, _, _ = nb.build_detection_model((704, 1280, 3), minimum_stride=2, is_train=False, backbone="effv2s",
                                           from_scratch=True, include_nms=False)
det_model.load_weights(f"{weights}/det_base/final_weights.h5")
l_det_model, _, _ = nb.build_detection_model((None, None, 3), minimum_stride=2, is_train=False, backbone="effv2s",
                                             from_scratch=True, include_nms=False)
l_det_model.load_weights(f"{weights}/det_v2s/final_weights.h5")
l_det_heatmap, _, _ = nb.build_detection_model((None, None, 3), minimum_stride=2, is_train=False, backbone="effv2s",
                                               from_scratch=True, include_nms=False, return_heatmap=True)
l_det_heatmap.load_weights(f"{weights}/det_v2s/final_weights.h5")
team_model, _, _, _ = nb.build_model_team(input_shape=(96 + 32, 64 + 32, 3), backbone="effv2s", is_train=False,
                                          from_scratch=True)
team_model.load_weights(f"{weights}/team/final_weights.h5")

FRAME = tf.TensorSpec([1, 720, 1280, 3], tf.uint8, name="frame")


def rgb(frame):
    return tf.cast(frame, tf.float32) / 255.0  # NFL_Predictor.preprocess_rgb


# ----- the wrappers: the tensor code of detector2stage_ensemble_batch and mapper_ensemble around the models -----
@tf.function(input_signature=[FRAME])
def det1(frame):
    boxes, scores = det_model(tf.image.resize(rgb(frame), (704, 1280), method="bilinear"))
    return {"boxes": boxes, "scores": scores}


@tf.function(input_signature=[FRAME, tf.TensorSpec([2], tf.int32, name="hw")])
def det2(frame, hw):
    boxes, scores = l_det_model(tf.image.resize(rgb(frame), hw, method="bicubic"))
    return {"boxes": boxes, "scores": scores}


@tf.function(input_signature=[tf.TensorSpec([1, None], tf.float32, name="image"), tf.TensorSpec([2], tf.int32, name="hw")])
def det2_heatmap(image, hw):
    offsets, centers = l_det_heatmap(tf.reshape(image, tf.stack([1, hw[0], hw[1], 3])))
    return {"offsets": offsets, "centers": centers}


@tf.function(input_signature=[FRAME, tf.TensorSpec([1, None, 4], tf.float32, name="boxes"),
                              tf.TensorSpec([1, 1], tf.float32, name="helmet_size")])
def mapper(frame, boxes, helmet_size):
    size = helmet_size
    input_rgb = rgb(frame)
    map_img = tf.image.resize(input_rgb, (512, 896), method="bilinear")
    box_tlbr = boxes / tf.constant([[[720, 1280, 720, 1280]]], tf.float32)
    preds = map_model([map_img, box_tlbr, size])
    pred_team = team_model([input_rgb, box_tlbr, size])
    return {"location": preds[0], "simmat": pred_team[0][..., 0], "teamvec": pred_team[1]}


# ----- TensorFlow's outputs on sample frames; the post-processing between the models as in the notebook -----
def stage1_postprocess(boxes, scores):
    """Soft-NMS and the helmet sizes of detector2stage_ensemble_batch, for one frame without history (HelmetSizeHist
    with count 0 returns the mean of the frame)."""
    box, score = nb.soft_nms_layer([boxes, scores])
    box = box * tf.constant([[720 / 704, 1280 / 1280, 720 / 704, 1280 / 1280]], tf.float32)
    box = tf.clip_by_value(box, tf.constant([0., 0., 0., 0.]), tf.constant([720., 1280., 720., 1280.]))
    hw = box[:, 2:4] - box[:, :2]
    size_normal = tf.math.sqrt(hw[:, 0] * hw[:, 1])
    mean_size_normal = float(tf.reduce_mean(size_normal))
    mean_size_select = float(tf.reduce_mean(tf.boolean_mask(size_normal, score > 0.25)))
    rate_to_25 = 25. / mean_size_normal
    return np.array([64 * ((rate_to_25 * 720) // 64), 64 * ((rate_to_25 * 1280) // 64)], np.int32), mean_size_select


def stage2_boxes(boxes, scores, hw):
    box, score = nb.soft_nms_layer([boxes, scores], score_threshold=0.08, max_output_size=30)
    box = box * tf.cast(tf.stack([[720 / hw[0], 1280 / hw[1], 720 / hw[0], 1280 / hw[1]]]), tf.float32)
    box = tf.clip_by_value(box, tf.constant([0., 0., 0., 0.]), tf.constant([720., 1280., 720., 1280.]))
    return box.numpy()


reference_path = f"{out_dir}/tf_reference_{game_play}_{view}.npz"
cap = cv2.VideoCapture(f"{KAGGLE}/competition/train/{game_play}_{view}.mp4")
reference = {}
frame_number = 0
for wanted in ([] if os.path.exists(reference_path) else sample_frames):
    while frame_number < wanted:
        ok, img = cap.read()
        frame_number += 1
        assert ok, f"video ends before frame {wanted}"
    frame = cv2.cvtColor(img, cv2.COLOR_BGR2RGB)[np.newaxis]
    out1 = det1(tf.constant(frame))
    hw, mean_size_select = stage1_postprocess(out1["boxes"], out1["scores"])
    out2 = det2(tf.constant(frame), tf.constant(hw))
    tlbr = stage2_boxes(out2["boxes"], out2["scores"], hw)[np.newaxis].astype(np.float32)
    size = np.array([[mean_size_select / np.sqrt(720. * 1280.)]], np.float32)
    out3 = mapper(tf.constant(frame), tf.constant(tlbr), tf.constant(size))
    f = f"f{wanted}"
    reference.update({f"{f}_frame": frame, f"{f}_hw": hw, f"{f}_tlbr": tlbr, f"{f}_size": size})
    reference.update({f"{f}_det1_{k}": v.numpy() for k, v in out1.items()})
    reference.update({f"{f}_det2_{k}": v.numpy() for k, v in out2.items()})
    reference.update({f"{f}_mapper_{k}": v.numpy() for k, v in out3.items()})
    print(f"frame {wanted}: stage 2 at {hw.tolist()}, {tlbr.shape[1]} boxes, size {size[0, 0]:.5f}")
if reference:
    np.savez_compressed(reference_path, **reference)

# ----- SavedModel: OpenVINO's TensorFlow frontend supports CropAndResize, its ONNX frontend does not support the Resize
# mode (tf_crop_and_resize) that tf2onnx makes of it -----
exports = [("det1", det1), ("det2", det2_heatmap), ("mapper", mapper)]
only = os.environ.get("EXPORT_ONLY")
exports = [(name, function) for name, function in exports if not only or name in only.split(",")]
for name, function in exports:
    module = tf.Module()
    module.f = function
    module.models = [det_model, l_det_heatmap, map_model, team_model]  # tracks the variables that the function captures
    tf.saved_model.save(module, f"{out_dir}/{name}", signatures={"serving_default": function})
    print(f"{name}: SavedModel written")

# ----- ONNX -----
import tf2onnx  # noqa: E402

for name, function in exports:
    tf2onnx.convert.from_function(function, input_signature=function.input_signature, opset=15,
                                  output_path=f"{out_dir}/{name}.onnx")
    print(f"{name}.onnx: {os.path.getsize(f'{out_dir}/{name}.onnx') / 1e6:.1f} MB")
