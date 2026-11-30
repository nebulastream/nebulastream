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

"""Milestone M4: the mapper (map and team model) as export_models.py exports it, but without the ONNX Loop that tf2onnx makes
of tf.image.crop_and_resize (one iteration per helmet, which keeps the GPU waiting). Before the models are built,
tf.image.crop_and_resize is replaced by `crop_and_resize_gather`: the same bilinear sampling (TensorFlow's kernel arithmetic,
extrapolation value outside the image) for all boxes at once, with GatherND. Checks the replacement against TensorFlow's
op on random images and boxes (some reaching outside the image), then writes OUT_DIR/mapper.onnx and lists its op types.
Usage: uv run export_mapper_noloop.py OUT_DIR"""

import collections
import os
import sys

import numpy as np

from kmat_loader import KAGGLE, load_notebook

out_dir = sys.argv[1]
os.makedirs(out_dir, exist_ok=True)
nb = load_notebook()
tf = nb.tf
original_crop_and_resize = tf.image.crop_and_resize


def crop_and_resize_gather(image, boxes, box_indices, crop_size, method="bilinear", extrapolation_value=0.0, name=None):
    """tf.image.crop_and_resize (bilinear) without a loop over the boxes, as TensorFlow's kernel computes it:
    in_y = y1·(H−1) + y·(y2−y1)·(H−1)/(crop_h−1) (the box centre for crop_h = 1), rows and columns outside [0, H−1] or
    [0, W−1] get the extrapolation value, else top = tl + (tr−tl)·x_lerp, bottom likewise, out = top + (bottom−top)·y_lerp."""
    assert method == "bilinear"
    crop_h, crop_w = int(crop_size[0]), int(crop_size[1])
    shape = tf.shape(image)
    height_minus_1 = tf.cast(shape[1] - 1, tf.float32)
    width_minus_1 = tf.cast(shape[2] - 1, tf.float32)
    y1, x1, y2, x2 = tf.unstack(tf.cast(boxes, tf.float32), axis=1)

    def positions(start, end, size_minus_1, crop):
        if crop > 1:
            scale = (end - start) * size_minus_1 / float(crop - 1)
            return start[:, None] * size_minus_1 + tf.range(crop, dtype=tf.float32)[None, :] * scale[:, None]
        return (0.5 * (start + end) * size_minus_1)[:, None]

    in_y = positions(y1, y2, height_minus_1, crop_h)  # [N, crop_h]
    in_x = positions(x1, x2, width_minus_1, crop_w)  # [N, crop_w]
    valid = tf.logical_and(tf.logical_and(in_y >= 0.0, in_y <= height_minus_1)[:, :, None],
                           tf.logical_and(in_x >= 0.0, in_x <= width_minus_1)[:, None, :])  # [N, crop_h, crop_w]
    top_y, bottom_y = tf.floor(in_y), tf.math.ceil(in_y)
    left_x, right_x = tf.floor(in_x), tf.math.ceil(in_x)
    y_lerp = (in_y - top_y)[:, :, None, None]
    x_lerp = (in_x - left_x)[:, None, :, None]

    def index(values, upper):
        return tf.cast(tf.clip_by_value(values, 0.0, upper), tf.int32)

    top_y, bottom_y = index(top_y, height_minus_1), index(bottom_y, height_minus_1)
    left_x, right_x = index(left_x, width_minus_1), index(right_x, width_minus_1)
    count = tf.shape(boxes)[0]
    batch = tf.broadcast_to(tf.cast(box_indices, tf.int32)[:, None, None], [count, crop_h, crop_w])

    def gather(rows, columns):
        rows = tf.broadcast_to(rows[:, :, None], [count, crop_h, crop_w])
        columns = tf.broadcast_to(columns[:, None, :], [count, crop_h, crop_w])
        return tf.gather_nd(image, tf.stack([batch, rows, columns], axis=-1))

    top_left, top_right = gather(top_y, left_x), gather(top_y, right_x)
    bottom_left, bottom_right = gather(bottom_y, left_x), gather(bottom_y, right_x)
    top = top_left + (top_right - top_left) * x_lerp
    bottom = bottom_left + (bottom_right - bottom_left) * x_lerp
    result = top + (bottom - top) * y_lerp
    return tf.where(valid[:, :, :, None], result, tf.cast(extrapolation_value, result.dtype))


# ----- the replacement against TensorFlow's op -----
rng = np.random.default_rng(0)
for crop_size, boxes_count in (((16, 16), 40), ((24, 16), 23), ((96 + 32, 64 + 32), 7), ((1, 5), 3)):
    images = rng.random((2, 90, 160, 3), dtype=np.float32)
    corners = rng.uniform(-0.2, 1.2, (boxes_count, 2, 2)).astype(np.float32)
    boxes = np.concatenate([corners.min(axis=1), corners.max(axis=1)], axis=1)[:, [0, 1, 2, 3]]
    boxes = np.stack([boxes[:, 0], boxes[:, 1], boxes[:, 2], boxes[:, 3]], axis=1)
    indices = rng.integers(0, 2, boxes_count).astype(np.int32)
    expected = original_crop_and_resize(images, boxes, indices, crop_size, method="bilinear").numpy()
    actual = crop_and_resize_gather(tf.constant(images), tf.constant(boxes), tf.constant(indices), crop_size).numpy()
    print(f"crop {crop_size}, {boxes_count} boxes: max difference to tf.image.crop_and_resize {np.max(np.abs(expected - actual)):.3e}",
          flush=True)

tf.image.crop_and_resize = crop_and_resize_gather

# ----- the mapper, as in export_models.py -----
weights = f"{KAGGLE}/weights/model/weights"
train_map_model, map_model, _, _, _ = nb.build_model_map((None, None, 3), minimum_stride=512 // 128, is_train=False,
                                                         backbone="effv2s", from_scratch=True)
train_map_model.load_weights(f"{weights}/map/final_weights.h5")
team_model, _, _, _ = nb.build_model_team(input_shape=(96 + 32, 64 + 32, 3), backbone="effv2s", is_train=False,
                                          from_scratch=True)
team_model.load_weights(f"{weights}/team/final_weights.h5")
FRAME = tf.TensorSpec([1, 720, 1280, 3], tf.uint8, name="frame")


@tf.function(input_signature=[FRAME, tf.TensorSpec([1, None, 4], tf.float32, name="boxes"),
                              tf.TensorSpec([1, 1], tf.float32, name="helmet_size")])
def mapper(frame, boxes, helmet_size):
    input_rgb = tf.cast(frame, tf.float32) / 255.0
    map_img = tf.image.resize(input_rgb, (512, 896), method="bilinear")
    box_tlbr = boxes / tf.constant([[[720, 1280, 720, 1280]]], tf.float32)
    preds = map_model([map_img, box_tlbr, helmet_size])
    pred_team = team_model([input_rgb, box_tlbr, helmet_size])
    return {"location": preds[0], "simmat": pred_team[0][..., 0], "teamvec": pred_team[1]}


import onnx  # noqa: E402
import tf2onnx  # noqa: E402

path = f"{out_dir}/mapper.onnx"
tf2onnx.convert.from_function(mapper, input_signature=mapper.input_signature, opset=15, output_path=path)
ops = collections.Counter(node.op_type for node in onnx.load(path).graph.node)
print(f"mapper.onnx: {os.path.getsize(path) / 1e6:.1f} MB, Loop nodes: {ops.get('Loop', 0)}, GatherND nodes: {ops.get('GatherND', 0)}")
