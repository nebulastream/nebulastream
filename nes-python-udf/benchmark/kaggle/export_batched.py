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

"""Milestone M4: det1 and det2 (heatmap form) as in export_models.py, but with a free batch dimension, to measure batching:
- det1.onnx: frame [B, 720, 1280, 3] uint8 → boxes [B, 225280, 4], scores [B, 225280, 1];
- det2.onnx: image [B, h·w·3] float32 (all images of a batch have the same size), hw [2] → offsets, centers [B, h/2, w/2, ·].
Usage: uv run export_batched.py OUT_DIR"""

import os
import sys

from kmat_loader import KAGGLE, load_notebook

out_dir = sys.argv[1]
os.makedirs(out_dir, exist_ok=True)
nb = load_notebook()
tf = nb.tf
weights = f"{KAGGLE}/weights/model/weights"

det_model, _, _ = nb.build_detection_model((704, 1280, 3), minimum_stride=2, is_train=False, backbone="effv2s",
                                           from_scratch=True, include_nms=False)
det_model.load_weights(f"{weights}/det_base/final_weights.h5")
l_det_heatmap, _, _ = nb.build_detection_model((None, None, 3), minimum_stride=2, is_train=False, backbone="effv2s",
                                               from_scratch=True, include_nms=False, return_heatmap=True)
l_det_heatmap.load_weights(f"{weights}/det_v2s/final_weights.h5")


@tf.function(input_signature=[tf.TensorSpec([None, 720, 1280, 3], tf.uint8, name="frame")])
def det1(frame):
    boxes, scores = det_model(tf.image.resize(tf.cast(frame, tf.float32) / 255.0, (704, 1280), method="bilinear"))
    return {"boxes": boxes, "scores": scores}


@tf.function(input_signature=[tf.TensorSpec([None, None], tf.float32, name="image"), tf.TensorSpec([2], tf.int32, name="hw")])
def det2(image, hw):
    offsets, centers = l_det_heatmap(tf.reshape(image, tf.stack([-1, hw[0], hw[1], 3])))
    return {"offsets": offsets, "centers": centers}


import tf2onnx  # noqa: E402

for name, function in (("det1", det1), ("det2", det2)):
    tf2onnx.convert.from_function(function, input_signature=function.input_signature, opset=15, output_path=f"{out_dir}/{name}.onnx")
    print(f"{name}.onnx: {os.path.getsize(f'{out_dir}/{name}.onnx') / 1e6:.1f} MB")
