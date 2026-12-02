# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""UDFs of the NFL helmet assignment pipeline in NES (see ../PLAN.md), milestone M2: the code between K_mat's models, from
detector2stage_ensemble_batch and run_detection_ensemble_batch of his notebook. The model outputs come from
MODEL_INFERENCE as raw float32 bytes: boxes [M, 4] (top, left, bottom, right) and scores [M, 1].

The helmet size of stage 1 is the mean of the current frame. The notebook keeps a running mean over the frames
(HelmetSizeHist); with no history, the running mean is the mean of the frame."""

import heapq

import numpy as np


def _f(value: float) -> float:
    """Rounds to float32. Rounding each +, -, *, / of float32 values from float64 gives the float32 result exactly."""
    return float(np.float32(value))


def _iou(boxes, i: int, j: int) -> float:
    """IOU of tensorflow/core/kernels/image/non_max_suppression_op.cc, in float32: corners in any order, 0 for an empty
    box."""
    ymin_i = min(boxes[i, 0], boxes[i, 2])
    xmin_i = min(boxes[i, 1], boxes[i, 3])
    ymax_i = max(boxes[i, 0], boxes[i, 2])
    xmax_i = max(boxes[i, 1], boxes[i, 3])
    ymin_j = min(boxes[j, 0], boxes[j, 2])
    xmin_j = min(boxes[j, 1], boxes[j, 3])
    ymax_j = max(boxes[j, 0], boxes[j, 2])
    xmax_j = max(boxes[j, 1], boxes[j, 3])
    area_i = _f(_f(ymax_i - ymin_i) * _f(xmax_i - xmin_i))
    area_j = _f(_f(ymax_j - ymin_j) * _f(xmax_j - xmin_j))
    if area_i <= 0.0 or area_j <= 0.0:
        return 0.0
    inter_h = max(_f(min(ymax_i, ymax_j) - max(ymin_i, ymin_j)), 0.0)
    inter_w = max(_f(min(xmax_i, xmax_j) - max(xmin_i, xmin_j)), 0.0)
    inter = _f(inter_h * inter_w)
    return _f(inter / _f(_f(area_i + area_j) - inter))


def soft_nms(boxes, scores, score_threshold: float, max_output_size: int, iou_threshold: float = 0.70,
             sigma: float = 0.5):
    """soft_nms_layer of model_detection.py: the boxes with score > score_threshold, then
    tf.image.non_max_suppression_with_scores (Gaussian soft-NMS). Returns the selected boxes [K, 4] and scores [K].
    With soft-NMS (sigma > 0), TensorFlow 2.10 ignores iou_threshold: the differential test against it (check_detection.py)
    fails with a hard cut-off or with a weight of 0 above the threshold."""
    # TensorFlow takes the thresholds as float32 tensors.
    score_threshold = _f(score_threshold)
    keep = scores > np.float32(score_threshold)
    boxes = boxes[keep].astype(np.float64)
    candidate_scores = scores[keep].astype(np.float64)
    scale = _f(-0.5 / _f(sigma))
    # The candidate order of TensorFlow: higher score first, then lower index.
    queue = [(-candidate_scores[i], i, 0) for i in range(len(candidate_scores)) if candidate_scores[i] > score_threshold]
    heapq.heapify(queue)
    selected = []
    selected_scores = []
    while len(selected) < max_output_size and len(queue) > 0:
        negative_score, index, suppress_begin = heapq.heappop(queue)
        original_score = -negative_score
        score = original_score
        j = len(selected) - 1
        while j >= suppress_begin:
            similarity = _iou(boxes, index, selected[j])
            weight = _f(np.exp(_f(_f(scale * similarity) * similarity)))
            score = _f(score * weight)
            if score <= score_threshold:
                break
            j -= 1
        if score == original_score:
            selected.append(index)
            selected_scores.append(score)
        elif score > score_threshold:
            heapq.heappush(queue, (-score, index, len(selected)))
    out_boxes = np.zeros((len(selected), 4), dtype=np.float32)
    out_scores = np.zeros(len(selected), dtype=np.float32)
    for k in range(len(selected)):
        for c in range(4):
            out_boxes[k, c] = np.float32(boxes[selected[k], c])
        out_scores[k] = np.float32(selected_scores[k])
    return out_boxes, out_scores


# ----- the bicubic resize of stage 2: tf.image.resize(method="bicubic") of TensorFlow 2.10 (ResizeBicubic with
# half_pixel_centers, Keys cubic a = -0.5), from tensorflow/core/kernels/image/resize_bicubic_op.cc -----
_TABLE_SIZE = 1024


def _keys_table():
    """InitCoeffsTable(-0.5): the coefficients at 1025 positions, computed in double from a float x, stored as float."""
    a = -0.5
    table = [0.0] * ((_TABLE_SIZE + 1) * 2)
    for i in range(_TABLE_SIZE + 1):
        x = _f(i * 1.0 / _TABLE_SIZE)
        table[i * 2] = _f(((a + 2) * x - (a + 3)) * x * x + 1)
        x = _f(x + 1.0)
        table[i * 2 + 1] = _f(((a * x - 5 * a) * x + 8 * a) * x - 4 * a)
    return table


def _resize_weights(in_size: int, out_size: int, table):
    """GetWeightsAndIndices<HalfPixelScaler, use_keys_cubic=true> for each output position: 4 indices and weights; samples
    outside the image get weight 0, and the weights are normalized to sum 1."""
    scale = _f(float(in_size) / float(out_size))
    indices = np.zeros((out_size, 4), dtype=np.int64)
    weights = np.zeros((out_size, 4), dtype=np.float64)
    for out_loc in range(out_size):
        in_loc_f = _f(_f(float(out_loc) + 0.5) * scale)
        in_loc_f = _f(in_loc_f - 0.5)
        in_loc = int(np.floor(in_loc_f))
        delta = _f(in_loc_f - float(in_loc))
        offset = int(np.rint(delta * _TABLE_SIZE))  # lrintf: round half to even
        coefficients = (table[offset * 2 + 1], table[offset * 2], table[(_TABLE_SIZE - offset) * 2],
                        table[(_TABLE_SIZE - offset) * 2 + 1])
        total = 0.0
        for t in range(4):
            wanted = in_loc - 1 + t
            index = min(max(wanted, 0), in_size - 1)
            indices[out_loc, t] = index
            weights[out_loc, t] = coefficients[t] if index == wanted else 0.0
            total = _f(total + weights[out_loc, t])
        if abs(total) >= 1000.0 * 1.1754943508222875e-38:
            one_over = _f(1.0 / total)
            for t in range(4):
                weights[out_loc, t] = _f(weights[out_loc, t] * one_over)
    return indices, weights


def resize_bicubic(frame_bytes, hw_bytes):
    """The input of det2 (float32 [h·w·3] bytes): the frame (uint8 RGB 720×1280) / 255, resized to hw as
    tf.image.resize(method="bicubic"): interpolated along y, then along x, each as w0·v0 + w1·v1 + w2·v2 + w3·v3 in
    float32. This order matches TensorFlow in every value (check_detection.py); x first does not."""
    hw = np.frombuffer(hw_bytes, dtype=np.int32)
    out_h = int(hw[0])
    out_w = int(hw[1])
    frame = np.frombuffer(frame_bytes, dtype=np.uint8)
    lut = np.zeros(256, dtype=np.float32)
    for v in range(256):
        lut[v] = np.float32(np.float32(v) / np.float32(255.0))
    table = _keys_table()
    y_index, y_weight = _resize_weights(720, out_h, table)
    x_index, x_weight = _resize_weights(1280, out_w, table)
    # Pass 1: along y, for every input column.
    columns = np.zeros((out_h, 1280 * 3), dtype=np.float32)
    for y in range(out_h):
        r0 = int(y_index[y, 0]) * 1280 * 3
        r1 = int(y_index[y, 1]) * 1280 * 3
        r2 = int(y_index[y, 2]) * 1280 * 3
        r3 = int(y_index[y, 3]) * 1280 * 3
        w0 = float(y_weight[y, 0])
        w1 = float(y_weight[y, 1])
        w2 = float(y_weight[y, 2])
        w3 = float(y_weight[y, 3])
        for k in range(1280 * 3):
            value = _f(w0 * float(lut[int(frame[r0 + k])]))
            value = _f(value + _f(w1 * float(lut[int(frame[r1 + k])])))
            value = _f(value + _f(w2 * float(lut[int(frame[r2 + k])])))
            value = _f(value + _f(w3 * float(lut[int(frame[r3 + k])])))
            columns[y, k] = np.float32(value)
    # Pass 2: along x.
    out = np.zeros(out_h * out_w * 3, dtype=np.float32)
    for y in range(out_h):
        base = y * out_w * 3
        for x in range(out_w):
            i0 = int(x_index[x, 0]) * 3
            i1 = int(x_index[x, 1]) * 3
            i2 = int(x_index[x, 2]) * 3
            i3 = int(x_index[x, 3]) * 3
            w0 = float(x_weight[x, 0])
            w1 = float(x_weight[x, 1])
            w2 = float(x_weight[x, 2])
            w3 = float(x_weight[x, 3])
            for c in range(3):
                value = _f(w0 * float(columns[y, i0 + c]))
                value = _f(value + _f(w1 * float(columns[y, i1 + c])))
                value = _f(value + _f(w2 * float(columns[y, i2 + c])))
                value = _f(value + _f(w3 * float(columns[y, i3 + c])))
                out[base + x * 3 + c] = np.float32(value)
    return out.tobytes()


def _detections(boxes_bytes, scores_bytes):
    boxes = np.frombuffer(boxes_bytes, dtype=np.float32).reshape((-1, 4))
    scores = np.frombuffer(scores_bytes, dtype=np.float32)
    return boxes, scores


def _scale_clip(boxes, scale_h: float, scale_w: float):
    """box * [[scale_h, scale_w, scale_h, scale_w]], clipped to the 720×1280 frame, in float32 as the notebook."""
    out = np.zeros(boxes.shape, dtype=np.float32)
    limits = (720.0, 1280.0, 720.0, 1280.0)
    scales = (np.float32(scale_h), np.float32(scale_w), np.float32(scale_h), np.float32(scale_w))
    for k in range(boxes.shape[0]):
        for c in range(4):
            value = np.float32(boxes[k, c] * scales[c])
            out[k, c] = np.float32(min(max(float(value), 0.0), limits[c]))
    return out


def _stage1_sizes(boxes_bytes, scores_bytes):
    """The helmet sizes of stage 1: mean sqrt(h·w) of all boxes after soft-NMS, and of the boxes with score > 0.25."""
    boxes, scores = _detections(boxes_bytes, scores_bytes)
    box, score = soft_nms(boxes, scores, 0.10, 30)
    box = _scale_clip(box, 720.0 / 704.0, 1280.0 / 1280.0)
    total = 0.0
    total_select = 0.0
    count_select = 0
    for k in range(box.shape[0]):
        size = float(np.float32(np.sqrt(np.float32(np.float32(box[k, 2] - box[k, 0]) * np.float32(box[k, 3] - box[k, 1])))))
        total += size
        if score[k] > 0.25:
            total_select += size
            count_select += 1
    mean_normal = total / box.shape[0] if box.shape[0] > 0 else 20.0  # HelmetSizeHist keeps its start value 20
    mean_select = total_select / count_select if count_select > 0 else 20.0
    return mean_normal, mean_select


def stage2_hw(boxes_bytes, scores_bytes):
    """The input size of stage 2 (int32 [2], bytes): 64 * ((25 / mean helmet size * 720) // 64), and the same for 1280."""
    mean_normal, _ = _stage1_sizes(boxes_bytes, scores_bytes)
    rate = np.float32(25.0 / mean_normal)
    hw = np.zeros(2, dtype=np.int32)
    hw[0] = np.int32(64.0 * float(np.floor(np.float32(rate * np.float32(720.0)) / np.float32(64.0))))
    hw[1] = np.int32(64.0 * float(np.floor(np.float32(rate * np.float32(1280.0)) / np.float32(64.0))))
    return hw.tobytes()


def stage2_hw_max(boxes_bytes, scores_bytes, max_pixels):
    """stage2_hw with at most `max_pixels` pixels (M5_DET2_MAX_PIXELS): a frame with smaller helmets is zoomed less. Frames below the
    limit keep the size of stage2_hw."""
    mean_normal, _ = _stage1_sizes(boxes_bytes, scores_bytes)
    rate = np.float32(min(25.0 / mean_normal, float(np.sqrt(float(max_pixels) / (720.0 * 1280.0)))))
    hw = np.zeros(2, dtype=np.int32)
    hw[0] = np.int32(64.0 * float(np.floor(np.float32(rate * np.float32(720.0)) / np.float32(64.0))))
    hw[1] = np.int32(64.0 * float(np.floor(np.float32(rate * np.float32(1280.0)) / np.float32(64.0))))
    return hw.tobytes()


# Heights of stage2_hw_ladder, 17-29% apart (multiples of 64, within det2's profile 192..2240).
_LADDER_HEIGHTS = [256, 320, 384, 448, 576, 704, 896, 1152, 1408, 1792, 2240]


def stage2_hw_ladder(boxes_bytes, scores_bytes):
    """stage2_hw with few sizes (M5_DET2_LADDER=1): the height of the ladder nearest to 25 / mean helmet size * 720 on a log
    scale (at most about 13% off between two steps), and the width 64 * ((height * 1280 / 720) // 64). TensorRT then needs one execution context
    and CUDA graph per ladder step instead of one per size."""
    mean_normal, _ = _stage1_sizes(boxes_bytes, scores_bytes)
    target = float(np.float32(25.0 / mean_normal)) * 720.0
    best = _LADDER_HEIGHTS[0]
    for height in _LADDER_HEIGHTS:
        if abs(np.log(float(height) / target)) < abs(np.log(float(best) / target)):
            best = height
    hw = np.zeros(2, dtype=np.int32)
    hw[0] = np.int32(best)
    hw[1] = np.int32(64 * ((best * 1280 // 720) // 64))
    return hw.tobytes()


def stage2_gh(hw_bytes):
    """det2 without a shape tensor (m5_det2_grid.py): uint8 zeros [h / 64], whose length gives det2 the height h of hw."""
    hw = np.frombuffer(hw_bytes, dtype=np.int32)
    return np.zeros(int(hw[0]) // 64, dtype=np.uint8).tobytes()


def stage2_gw(hw_bytes):
    """det2 without a shape tensor (m5_det2_grid.py): uint8 zeros [w / 64], whose length gives det2 the width w of hw."""
    hw = np.frombuffer(hw_bytes, dtype=np.int32)
    return np.zeros(int(hw[1]) // 64, dtype=np.uint8).tobytes()


def stage2_hw_code(boxes_bytes, scores_bytes) -> int:
    """The input size of stage 2 as stage2_hw computes it, as one number: h * 100000 + w (for measurements)."""
    mean_normal, _ = _stage1_sizes(boxes_bytes, scores_bytes)
    rate = np.float32(25.0 / mean_normal)
    h = int(64.0 * float(np.floor(np.float32(rate * np.float32(720.0)) / np.float32(64.0))))
    w = int(64.0 * float(np.floor(np.float32(rate * np.float32(1280.0)) / np.float32(64.0))))
    return h * 100000 + w


def map_size(boxes_bytes, scores_bytes):
    """The size input of the map and team models (float32 [1, 1], bytes): mean size of the boxes with score > 0.25
    / sqrt(720·1280)."""
    _, mean_select = _stage1_sizes(boxes_bytes, scores_bytes)
    size = np.zeros(1, dtype=np.float32)
    size[0] = np.float32(np.float32(mean_select) / np.float32(np.sqrt(720.0 * 1280.0)))
    return size.tobytes()


def _round_half_even(value: float) -> float:
    lower = float(np.floor(value))
    diff = value - lower
    if diff > 0.5:
        return lower + 1.0
    if diff < 0.5:
        return lower
    return lower + 1.0 if int(lower) % 2 != 0 else lower


def decode_boxes(offsets_bytes, centers_bytes, hw_bytes):
    """The boxes [h·w, 4] and scores [h·w] of det2 (stage 2, exported without its box decoding): get_box_tlbr_from_offsetimg
    and flatten_and_concat_with_box of model_detection.py, with minimum stride 2 at input size hw. The anchor of row i is
    tf.linspace(1, 2·h − 1, h)[i] = 2·i + 1 (exact in float32), so top = −offset + 2·i + 1 and bottom = offset + 2·i + 1, in
    float32 as TensorFlow; the same for left and right with the column."""
    hw = np.frombuffer(hw_bytes, dtype=np.int32)
    height = int(hw[0]) // 2
    width = int(hw[1]) // 2
    offsets = np.frombuffer(offsets_bytes, dtype=np.float32).reshape((height * width, 4))
    scores = np.frombuffer(centers_bytes, dtype=np.float32)
    boxes = np.zeros((height * width, 4), dtype=np.float32)
    for i in range(height):
        anchor_h = np.float32(2 * i + 1)
        for j in range(width):
            anchor_w = np.float32(2 * j + 1)
            k = i * width + j
            boxes[k, 0] = np.float32(anchor_h - offsets[k, 0])
            boxes[k, 1] = np.float32(anchor_w - offsets[k, 1])
            boxes[k, 2] = np.float32(offsets[k, 2] + anchor_h)
            boxes[k, 3] = np.float32(offsets[k, 3] + anchor_w)
    return boxes, scores


def stage2_boxes(offsets_bytes, centers_bytes, hw_bytes):
    """The helmets of a frame (float32 [K, 5] bytes: top, left, bottom, right, conf): the boxes of det2 (decode_boxes),
    soft-NMS of stage 2 (score > 0.08, at most 30), scaled to the frame, then the clean-up of run_detection_ensemble_batch:
    sorted by conf (descending), without boxes whose rounded (left, width, top, height) repeats an earlier one, and without
    boxes whose rounded height or width is not above 1."""
    boxes, scores = decode_boxes(offsets_bytes, centers_bytes, hw_bytes)
    return helmets_from_boxes(boxes, scores, np.frombuffer(hw_bytes, dtype=np.int32))


def helmets_from_boxes(boxes, scores, hw):
    """stage2_boxes after the decoding."""
    box, score = soft_nms(boxes, scores, 0.08, 30)
    box = _scale_clip(box, 720.0 / float(hw[0]), 1280.0 / float(hw[1]))
    order = sorted(range(box.shape[0]), key=lambda k: -float(score[k]))
    seen = set()
    rows = []
    for k in order:
        top = float(box[k, 0])
        left = float(box[k, 1])
        height = float(np.float32(box[k, 2] - box[k, 0]))
        width = float(np.float32(box[k, 3] - box[k, 1]))
        key = (_round_half_even(left), _round_half_even(width), _round_half_even(top), _round_half_even(height))
        if key in seen:
            continue
        seen.add(key)
        if _round_half_even(height) > 1.0 and _round_half_even(width) > 1.0:
            rows.append(k)
    out = np.zeros((len(rows), 5), dtype=np.float32)
    for r in range(len(rows)):
        k = rows[r]
        out[r, 0] = box[k, 0]
        out[r, 1] = box[k, 1]
        out[r, 2] = np.float32(box[k, 0] + np.float32(box[k, 2] - box[k, 0]))
        out[r, 3] = np.float32(box[k, 1] + np.float32(box[k, 3] - box[k, 1]))
        out[r, 4] = score[k]
    return out.tobytes()


def mapper_boxes(helmets_bytes):
    """The boxes input of the mapper (float32 [1, K, 4] bytes) from the helmets of stage2_boxes."""
    helmets = np.frombuffer(helmets_bytes, dtype=np.float32).reshape((-1, 5))
    return np.ascontiguousarray(helmets[:, 0:4]).tobytes()


def image_checksum(image_bytes):
    """sum(byte · (i mod 251 + 1)) over the bytes of a frame: compares the pixels of NES's Video source with OpenCV's."""
    image = np.frombuffer(image_bytes, dtype=np.uint8)
    total = 0
    for i in range(len(image)):
        total += int(image[i]) * (i % 251 + 1)
    return total


def _floats(raw_bytes):
    return " ".join(f"{float(v):.9g}" for v in np.frombuffer(raw_bytes, dtype=np.float32))


def m2_summary(hw_bytes, size_bytes, helmets_bytes, location_bytes, simmat_bytes, teamvec_bytes):
    """The per-frame results of the models and UDFs as text (9 significant digits), for check_nes_models.py:
    hw;size;helmets;location;simmat;teamvec, each a list of numbers separated by spaces."""
    hw = np.frombuffer(hw_bytes, dtype=np.int32)
    return ";".join([f"{int(hw[0])} {int(hw[1])}", _floats(size_bytes), _floats(helmets_bytes), _floats(location_bytes),
                     _floats(simmat_bytes), _floats(teamvec_bytes)])
