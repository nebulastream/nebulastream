# /// script
# requires-python = "==3.12.*"
# dependencies = ["openvino==2025.3.0", "numpy"]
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

"""Milestone M2: runs the ONNX models of export_models.py in OpenVINO (the version of NES, on the CPU) on the sample
frames and compares each output with TensorFlow's (det2 with the resize and the box decoding of udfs/kaggle_detection.py). Prints the largest absolute difference per output, and for the
detectors the score threshold check that decides which boxes go into soft-NMS (0.10 in stage 1, 0.08 in stage 2).
Usage: uv run check_models.py MODEL_DIR TF_REFERENCE.npz"""

import re
import sys

import os

import numpy as np
import openvino as ov

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_detection as kd  # noqa: E402

model_dir, reference_path = sys.argv[1], sys.argv[2]
# The format per model that OpenVINO converts: its ONNX frontend does not support the Resize mode tf_crop_and_resize that
# tf2onnx makes of CropAndResize (in the mapper), its TensorFlow frontend does not support ResizeBicubic (in det2).
paths = {"det1": "det1.onnx", "det2": "det2.onnx", "mapper": "mapper"}
reference = np.load(reference_path)
frames = sorted({int(m.group(1)) for k in reference.files if (m := re.match(r"f(\d+)_frame", k))})
core = ov.Core()
# ov.convert_model is the conversion of the ovc tool that NES runs.
models = {name: core.compile_model(ov.convert_model(f"{model_dir}/{paths[name]}"), "CPU") for name in ("det1", "det2", "mapper")}


def run(name, inputs):
    model = models[name]
    result = model(inputs)
    names = {}
    for output in model.outputs:
        for key in ("boxes", "scores", "offsets", "centers", "location", "simmat", "teamvec"):
            if any(key in n for n in output.get_names()):
                names[key] = result[output]
    return names


def compare(label, run_model, tf_out, threshold=None):
    try:
        ov_out = run_model()
    except RuntimeError as error:
        print(f"{label:>14} FAILED: {str(error).splitlines()[-1][:200]}")
        return
    for key, expected in tf_out.items():
        actual = ov_out[key]
        assert actual.shape == expected.shape, f"{label} {key}: shape {actual.shape} != {expected.shape}"
        diff = np.abs(actual.astype(np.float64) - expected)
        line = f"{label:>14} {key:>9} {str(expected.shape):>18}  max |diff| {diff.max():.3g}  (max |value| {np.abs(expected).max():.3g})"
        if threshold is not None and key == "scores":
            flips = int(np.sum((actual > threshold) != (expected > threshold)))
            line += f"  above {threshold}: {int(np.sum(expected > threshold))}, flipped {flips}"
        print(line)


for frame in frames:
    f = f"f{frame}"
    image = reference[f"{f}_frame"]
    tf_det = lambda stage: {k: reference[f"{f}_{stage}_{k}"] for k in ("boxes", "scores")}
    compare(f"frame {frame} det1", lambda: run("det1", {"frame": image}), tf_det("det1"), threshold=0.10)
    def det2():
        """det2 without its box decoding, decoded by the UDF code."""
        hw = reference[f"{f}_hw"]
        resized = np.frombuffer(kd.resize_bicubic(image.tobytes(), hw.tobytes()), dtype=np.float32)
        out = run("det2", {"image": resized.reshape(1, -1), "hw": hw})
        boxes, scores = kd.decode_boxes(out["offsets"].tobytes(), out["centers"].tobytes(), reference[f"{f}_hw"].tobytes())
        return {"boxes": boxes[np.newaxis], "scores": scores.reshape(1, -1, 1)}
    compare(f"frame {frame} det2", det2, tf_det("det2"), threshold=0.08)
    mapper_inputs = {"frame": image, "boxes": reference[f"{f}_tlbr"], "helmet_size": reference[f"{f}_size"]}
    compare(f"frame {frame} map", lambda: run("mapper", mapper_inputs),
            {k: reference[f"{f}_mapper_{k}"] for k in ("location", "simmat", "teamvec")})
