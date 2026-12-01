# /// script
# requires-python = "==3.12.*"
# dependencies = ["onnxruntime-gpu[cuda,cudnn]==1.22.0", "tensorrt-cu12-libs==10.9.0.34", "numpy"]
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

"""Milestone M5: accuracy and time of a stage-2 detector (export_det2_resize.py) on TensorRT through ONNX Runtime 1.22.0,
on the frames of m5_eval_set.py, at smaller input sizes and in INT8.
For each SCALE, a frame's input size is the pipeline's (stage2_hw) times SCALE, a multiple of 64, at least 192x320; smaller
helmets in the input (stage2_hw makes them about 25 px; SCALE 0.8 makes them 20 px). The helmets of a frame come from
stage2_boxes of udfs/kaggle_detection.py (decoding vectorized; soft-NMS of stage 2 only sees boxes above its threshold
0.08 anyway). Accuracy against the labelled boxes: average precision at IoU 0.35 and 0.5 (all frames, greedy matching by
confidence, all-point interpolation), and recall and precision at confidence 0.3. Time: GPU time per frame, one thread,
inputs in host memory, warm, the frames' own sizes.
PRECISION: fp16; qdq for a model with Q/DQ nodes (m5_det2_qdq.py); or int8 (INT8 with FP16 fallback; CALIBRATION is a TensorRT calibration cache in CACHE_DIR, made by
m5_det2_calibrate.py). Prints one line per scale: result,MODEL,PRECISION,SCALE,AP35,AP50,RECALL30,PRECISION30,MS_PER_FRAME,MEAN_H,MEAN_W
M5_MAX_HW=HxW: the largest input size of the TensorRT profile (default 2240x3968); larger frame sizes are cut to it.
Usage: uv run m5_det2_accuracy.py MODEL_NAME DET2.onnx EVAL.npz CACHE_DIR fp16|int8 SCALE[,SCALE...] [CALIBRATION]"""

import ctypes
import os
import sys
import time

import numpy as np
import tensorrt_libs

for library in ("libnvinfer.so.10", "libnvinfer_plugin.so.10", "libnvonnxparser.so.10"):
    ctypes.CDLL(os.path.join(os.path.dirname(tensorrt_libs.__file__), library), mode=ctypes.RTLD_GLOBAL)
import onnxruntime as ort  # noqa: E402

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_detection as kd  # noqa: E402

ort.preload_dlls()
ort.set_default_logger_severity(3)
name, path, eval_path, cache, precision, scales = sys.argv[1:7]
calibration = sys.argv[7] if len(sys.argv) > 7 else None
data = np.load(eval_path)
frames, hws, counts, labels = data["frames"], data["hw"], data["counts"], data["boxes"]
truth = np.split(labels, np.cumsum(counts)[:-1])
profile = lambda h, w: f"hw:{h}x{w}"  # noqa: E731
MAX_HW = [int(v) for v in os.environ.get("M5_MAX_HW", "2240x3968").split("x")]
options = {"trt_engine_cache_enable": "True", "trt_engine_cache_path": cache, "trt_timing_cache_enable": "True",
           "trt_timing_cache_path": cache, "trt_fp16_enable": "True", "trt_max_workspace_size": str(8 << 30),
           "trt_profile_min_shapes": profile(192, 320), "trt_profile_opt_shapes": profile(1600, 2880),
           "trt_profile_max_shapes": profile(*MAX_HW)}
if precision == "int8":
    options.update({"trt_int8_enable": "True", "trt_int8_calibration_table_name": calibration,
                    "trt_int8_use_native_calibration_table": "True"})
if precision == "qdq":  # a model with Q/DQ nodes (m5_det2_qdq.py): explicit INT8, the rest FP16
    options["trt_int8_enable"] = "True"
start = time.perf_counter()
session = ort.InferenceSession(path, providers=[("TensorrtExecutionProvider", options), ("CUDAExecutionProvider", {})])
print(f"{name} {precision}: session created in {time.perf_counter() - start:.0f} s", flush=True)
names = [o.name for o in session.get_outputs()]


def helmets(offsets, centers, hw):
    height, width = int(hw[0]) // 2, int(hw[1]) // 2
    offsets = offsets.reshape(height, width, 4)
    anchor_h = (2 * np.arange(height, dtype=np.float32) + 1)[:, None]
    anchor_w = (2 * np.arange(width, dtype=np.float32) + 1)[None, :]
    boxes = np.stack([anchor_h - offsets[..., 0], anchor_w - offsets[..., 1], offsets[..., 2] + anchor_h,
                      offsets[..., 3] + anchor_w], axis=-1).reshape(-1, 4).astype(np.float32)
    scores = centers.reshape(-1).astype(np.float32)
    keep = scores > np.float32(0.08)
    out = np.frombuffer(kd.helmets_from_boxes(boxes[keep], scores[keep], hw), dtype=np.float32).reshape(-1, 5)
    return out


def iou(box, others):
    top = np.maximum(box[0], others[:, 0])
    left = np.maximum(box[1], others[:, 1])
    bottom = np.minimum(box[2], others[:, 2])
    right = np.minimum(box[3], others[:, 3])
    inter = np.clip(bottom - top, 0, None) * np.clip(right - left, 0, None)
    area = (box[2] - box[0]) * (box[3] - box[1])
    areas = (others[:, 2] - others[:, 0]) * (others[:, 3] - others[:, 1])
    return inter / (area + areas - inter)


def evaluate(detections, threshold):
    """Greedy matching per frame in confidence order; AP over all frames (all-point interpolation)."""
    hits = []
    for found, expected in zip(detections, truth):
        used = np.zeros(len(expected), dtype=bool)
        for row in found[np.argsort(-found[:, 4], kind="stable")]:
            overlap = iou(row, expected) if len(expected) else np.zeros(0)
            overlap[used] = -1
            k = int(np.argmax(overlap)) if len(overlap) else -1
            matched = k >= 0 and overlap[k] >= threshold
            if matched:
                used[k] = True
            hits.append((float(row[4]), matched))
    hits.sort(key=lambda x: -x[0])
    total = int(counts.sum())
    tp = np.cumsum([h for _, h in hits])
    precision_curve = tp / np.arange(1, len(hits) + 1)
    recall_curve = tp / total
    envelope = np.maximum.accumulate(precision_curve[::-1])[::-1]
    ap = float(np.sum(np.diff(np.concatenate([[0.0], recall_curve])) * envelope))
    above = [h for c, h in hits if c >= 0.3]
    return ap, sum(above) / total, (sum(above) / len(above) if above else 0.0)


for scale in [float(s) for s in scales.split(",")]:
    sizes = [(min(MAX_HW[0], max(192, int(h * scale) // 64 * 64)), min(MAX_HW[1], max(320, int(w * scale) // 64 * 64)))
             for h, w in hws]
    detections = []
    gpu_seconds = 0.0
    for frame, (h, w) in zip(frames, sizes):
        hw = np.array([h, w], np.int32)
        inputs = {"frame": frame[None], "hw": hw}
        session.run(None, inputs)  # warm for this size
        begin = time.perf_counter()
        outputs = dict(zip(names, session.run(None, inputs)))
        gpu_seconds += time.perf_counter() - begin
        detections.append(helmets(outputs["offsets"], outputs["centers"], hw))
    ap35, recall, prec = evaluate(detections, 0.35)
    ap50, _, _ = evaluate(detections, 0.5)
    mean_h = np.mean([s[0] for s in sizes])
    mean_w = np.mean([s[1] for s in sizes])
    print(f"result,{name},{precision},{scale},{ap35:.4f},{ap50:.4f},{recall:.4f},{prec:.4f},"
          f"{gpu_seconds / len(frames) * 1000:.2f},{mean_h:.0f},{mean_w:.0f}", flush=True)
