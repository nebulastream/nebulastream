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

"""Milestone M4: det2 (heatmap form) with the bicubic resize inside, so that it takes the decoded frame (uint8
[1, 720, 1280, 3]) and hw (int32 [2]) instead of the 55 MB float32 image that the UDF resize_bicubic makes on the CPU.
The resize is `resize_bicubic_gather`: the arithmetic of udfs/kaggle_detection.py resize_bicubic (TensorFlow's
ResizeBicubic with half-pixel centers: the keys table of 1025 entries for a = -0.5, weights outside the image dropped
and the rest normalized, y first, then x, each tap added in float32 in the same order) with Gather instead of loops.
Checks it against tf.image.resize(method="bicubic") on random frames, writes OUT_DIR/det2.onnx, and writes test inputs
(random frames, hw, TensorFlow's resize of them) to OUT_DIR/det2_resize_check.npz for check_det2_resize.py.
DET2_BACKBONE (effv2s, effv2m, effv2l or effv2xl; default effv2s, the single-model detector) picks the stage-2 detector of
K_mat's ensemble (weights det_v2s ... det_v2xl). DET2_BATCH=1 exports frame as uint8 [B, 720, 1280, 3] (one hw for all
frames of a batch). The check file also holds TensorFlow's outputs of det2 (with
TensorFlow's resize) for its test inputs.
Usage: uv run export_det2_resize.py OUT_DIR"""

import os
import sys

import numpy as np

from kmat_loader import KAGGLE, load_notebook

out_dir = sys.argv[1]
os.makedirs(out_dir, exist_ok=True)
nb = load_notebook()
tf = nb.tf

TABLE_SIZE = 1024


def keys_table():
    """InitCoeffsTable(-0.5) as udfs/kaggle_detection.py _keys_table: computed in double, stored as float32."""
    a = -0.5
    table = np.zeros((TABLE_SIZE + 1) * 2, dtype=np.float32)
    for i in range(TABLE_SIZE + 1):
        x = float(np.float32(i * 1.0 / TABLE_SIZE))
        table[i * 2] = np.float32(((a + 2) * x - (a + 3)) * x * x + 1)
        x = float(np.float32(x + 1.0))
        table[i * 2 + 1] = np.float32(((a * x - 5 * a) * x + 8 * a) * x - 4 * a)
    return table


TABLE = keys_table()  # numpy; made a constant in each traced graph (a captured EagerTensor becomes an ONNX input)


STEP, STEPS = 64, 62  # stage2_hw gives multiples of 64; 62 * 64 = 3968, the largest width


def position_tables(in_size):
    """For every output size 64 * k (k = 1..62): the floor of the sample position and its table offset per output
    position, computed with the float32 arithmetic of _resize_weights. int32 [62, 3968] each, zero-padded."""
    in_locs = np.zeros((STEPS, STEP * STEPS), dtype=np.int32)
    offsets = np.zeros((STEPS, STEP * STEPS), dtype=np.int32)
    for k in range(1, STEPS + 1):
        out_size = STEP * k
        scale = np.float32(float(in_size) / float(out_size))
        in_loc_f = (np.arange(out_size, dtype=np.float32) + np.float32(0.5)) * scale - np.float32(0.5)
        in_loc = np.floor(in_loc_f)
        delta = in_loc_f - in_loc
        in_locs[k - 1, :out_size] = in_loc.astype(np.int32)
        offsets[k - 1, :out_size] = np.rint(delta.astype(np.float64) * TABLE_SIZE).astype(np.int32)  # half to even
    return in_locs, offsets


POSITIONS = {size: position_tables(size) for size in (720, 1280)}


def resize_weights(in_size, out_size):
    """Indices [out, 4] and normalized weights [out, 4] per output position, as _resize_weights. The sample positions
    and table offsets come from position_tables as int32 constants: in half precision, TensorRT would compute the
    positions of a 3968-wide output wrongly. out_size must be a multiple of 64 (as stage2_hw makes it)."""
    table = tf.constant(TABLE)
    row = out_size // STEP - 1
    in_loc = tf.gather(tf.constant(POSITIONS[in_size][0]), row)[:out_size]
    offset = tf.gather(tf.constant(POSITIONS[in_size][1]), row)[:out_size]
    coefficients = [tf.gather(table, offset * 2 + 1), tf.gather(table, offset * 2),
                    tf.gather(table, (TABLE_SIZE - offset) * 2), tf.gather(table, (TABLE_SIZE - offset) * 2 + 1)]
    indices, weights = [], []
    for t in range(4):
        wanted = in_loc - 1 + t
        index = tf.clip_by_value(wanted, 0, in_size - 1)
        indices.append(index)
        weights.append(tf.where(tf.equal(index, wanted), coefficients[t], tf.zeros_like(coefficients[t])))
    total = ((weights[0] + weights[1]) + weights[2]) + weights[3]
    one_over = 1.0 / total
    return indices, [w * one_over for w in weights]


def resize_bicubic_gather_batch(frame, hw):
    """frame uint8 [B, 720, 1280, 3], hw int32 [2] → float32 [B, h, w, 3]: each frame as resize_bicubic_gather."""
    values = tf.reshape(tf.cast(frame, tf.float32) / 255.0, [-1, 720, 1280 * 3])
    y_index, y_weight = resize_weights(720, hw[0])
    taps = [y_weight[t][None, :, None] * tf.gather(values, y_index[t], axis=1) for t in range(4)]
    columns = tf.reshape(((taps[0] + taps[1]) + taps[2]) + taps[3], tf.stack([-1, hw[0], 1280, 3]))
    x_index, x_weight = resize_weights(1280, hw[1])
    taps = [x_weight[t][None, None, :, None] * tf.gather(columns, x_index[t], axis=2) for t in range(4)]
    return ((taps[0] + taps[1]) + taps[2]) + taps[3]


def resize_bicubic_gather(frame, hw):
    """frame uint8 [1, 720, 1280, 3], hw int32 [2] → float32 [1, h, w, 3]: frame / 255, resized as resize_bicubic."""
    values = tf.reshape(tf.cast(frame, tf.float32) / 255.0, [720, 1280 * 3])
    y_index, y_weight = resize_weights(720, hw[0])
    taps = [y_weight[t][:, None] * tf.gather(values, y_index[t]) for t in range(4)]
    columns = tf.reshape(((taps[0] + taps[1]) + taps[2]) + taps[3], tf.stack([hw[0], 1280, 3]))
    x_index, x_weight = resize_weights(1280, hw[1])
    taps = [x_weight[t][None, :, None] * tf.gather(columns, x_index[t], axis=1) for t in range(4)]
    return (((taps[0] + taps[1]) + taps[2]) + taps[3])[None]


# ----- the resize against TensorFlow's -----
rng = np.random.default_rng(0)
for h, w in ((1600, 2880), (768, 1408), (320, 512), (2240, 3968)):
    frame = rng.integers(0, 256, (1, 720, 1280, 3), dtype=np.uint8)
    expected = tf.image.resize(tf.cast(frame, tf.float32) / 255.0, (h, w), method="bicubic").numpy()
    actual = resize_bicubic_gather(tf.constant(frame), tf.constant([h, w], tf.int32)).numpy()
    print(f"resize to {h}x{w}: max difference to tf.image.resize bicubic {np.max(np.abs(expected - actual)):.3e}, "
          f"values different {np.count_nonzero(expected != actual)} of {expected.size}", flush=True)
    frames = np.concatenate([frame, rng.integers(0, 256, (1, 720, 1280, 3), dtype=np.uint8)])
    batch = resize_bicubic_gather_batch(tf.constant(frames), tf.constant([h, w], tf.int32)).numpy()
    print(f"batched resize to {h}x{w}: values different from the single resize {np.count_nonzero(batch[:1] != actual)}",
          flush=True)

# ----- det2 with the resize -----
weights = f"{KAGGLE}/weights/model/weights"
backbone = os.environ.get("DET2_BACKBONE", "effv2s")
l_det_heatmap, _, _ = nb.build_detection_model((None, None, 3), minimum_stride=2, is_train=False, backbone=backbone,
                                               from_scratch=True, include_nms=False, return_heatmap=True)
l_det_heatmap.load_weights(f"{weights}/det_{backbone.replace('eff', '')}/final_weights.h5")
print(f"det2: {backbone}, {l_det_heatmap.count_params() / 1e6:.1f} M parameters", flush=True)


batched = os.environ.get("DET2_BATCH", "0") == "1"


@tf.function(input_signature=[tf.TensorSpec([None if batched else 1, 720, 1280, 3], tf.uint8, name="frame"),
                              tf.TensorSpec([2], tf.int32, name="hw")])
def det2(frame, hw):
    image = resize_bicubic_gather_batch(frame, hw) if batched else resize_bicubic_gather(frame, hw)
    offsets, centers = l_det_heatmap(image)
    return {"offsets": offsets, "centers": centers}


import tf2onnx  # noqa: E402

path = f"{out_dir}/det2.onnx"
tf2onnx.convert.from_function(det2, input_signature=det2.input_signature, opset=15, output_path=path)
print(f"det2.onnx: {os.path.getsize(path) / 1e6:.1f} MB", flush=True)

checks = {}
for index, (h, w) in enumerate(((768, 1408), (1600, 2880))):
    frame = rng.integers(0, 256, (1, 720, 1280, 3), dtype=np.uint8)
    checks[f"frame{index}"] = frame
    checks[f"hw{index}"] = np.array([h, w], np.int32)
    image = tf.image.resize(tf.cast(frame, tf.float32) / 255.0, (h, w), method="bicubic")
    checks[f"image{index}"] = image.numpy().reshape(1, -1)
    offsets, centers = l_det_heatmap(image)
    checks[f"offsets{index}"] = offsets.numpy()
    checks[f"centers{index}"] = centers.numpy()
np.savez(f"{out_dir}/det2_resize_check.npz", **checks)
print(f"{out_dir}/det2_resize_check.npz written")
