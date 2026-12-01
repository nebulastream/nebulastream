# /// script
# requires-python = "==3.12.*"
# dependencies = ["onnxruntime-gpu[cuda,cudnn]==1.22.0", "tensorrt-cu12-libs==10.9.0.34", "numpy", "opencv-python-headless", "scipy"]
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

"""Milestone M5: the mapper on the inputs of one frame (the frame of the video, the helmets of a dump of M4_DUMP_INPUTS=1
with one detector, helmet_size from det1) on the CPU provider (FP32), the CUDA provider (FP32) and TensorRT FP16 (the
profile of mapper.onnx.trt-profiles): are the locations finite, and how far do they differ?
Usage: uv run m5_mapper_nan.py VIDEO.mp4 FRAME_INDEX DUMP.csv FNO ONNX_DIR CACHE_DIR"""

import csv
import ctypes
import os
import sys

import cv2
import numpy as np
import tensorrt_libs

for library in ("libnvinfer.so.10", "libnvinfer_plugin.so.10", "libnvonnxparser.so.10"):
    ctypes.CDLL(os.path.join(os.path.dirname(tensorrt_libs.__file__), library), mode=ctypes.RTLD_GLOBAL)
import onnxruntime as ort  # noqa: E402

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_detection as kd  # noqa: E402
import kaggle_m4  # noqa: E402

ort.preload_dlls()
ort.set_default_logger_severity(3)
video, index, dump, fno, onnx_dir, cache = sys.argv[1], int(sys.argv[2]), sys.argv[3], int(sys.argv[4]), sys.argv[5], sys.argv[6]
capture = cv2.VideoCapture(video)
capture.set(cv2.CAP_PROP_POS_FRAMES, index)
ok, image = capture.read()
frame = cv2.cvtColor(image, cv2.COLOR_BGR2RGB)[None]
csv.field_size_limit(1 << 30)
row = next(r for r in csv.reader(open(dump)) if r[0] == str(fno))
helmets = kaggle_m4._unpack(bytes.fromhex(row[1]))[0]
boxes = np.frombuffer(kaggle_m4.mapper_boxes7(helmets), np.float32).reshape(1, -1, 4)
det1 = ort.InferenceSession(f"{onnx_dir}/det1.onnx", providers=["CUDAExecutionProvider"])
out = dict(zip([o.name for o in det1.get_outputs()], det1.run(None, {"frame": frame})))
size = np.frombuffer(kd.map_size(out["boxes"].tobytes(), out["scores"].tobytes()), np.float32).reshape(1, 1)
print(f"frame {index}: {boxes.shape[1]} boxes, helmet_size {size[0, 0]:.6f}")
feed = {"boxes": boxes, "frame": frame, "helmet_size": size}
profile = open(f"{onnx_dir}/mapper.onnx.trt-profiles").read().split()
options = {"trt_engine_cache_enable": "True", "trt_engine_cache_path": cache, "trt_fp16_enable": "True",
           "trt_profile_min_shapes": profile[0], "trt_profile_opt_shapes": profile[1], "trt_profile_max_shapes": profile[2]}
results = {}
for label, providers in (("CPU FP32", ["CPUExecutionProvider"]), ("CUDA FP32", ["CUDAExecutionProvider"]),
                         ("TensorRT FP16", [("TensorrtExecutionProvider", options), "CUDAExecutionProvider"])):
    session = ort.InferenceSession(f"{onnx_dir}/mapper.onnx", providers=providers)
    outputs = dict(zip([o.name for o in session.get_outputs()], session.run(None, feed)))
    results[label] = outputs
    print(label + ": " + ", ".join(f"{k} finite {int(np.isfinite(v).sum())}/{v.size}, max |x| {np.nanmax(np.abs(v)) if np.isfinite(v).any() else float('nan'):.3g}"
                                   for k, v in outputs.items()), flush=True)
