# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the vision_yolos case: test images, ONNX export, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- inputs/pre.jsonl: the test images of tools/mlvision.py as raw RGB rows [width, height, base64].
- Exports YolosForObjectDetection as a stock export (as optimum exports it for object-detection, no wrapper for NES): input
  pixel_values float32 [batch, 3, 512, 512] (the fixed size of verbatim_pre.py; the trace interpolates the position
  embeddings for it), outputs logits float32 [batch, 100, 92] and pred_boxes float32 [batch, 100, 4]. As optimum does,
  the export keeps only these two outputs of the model (not last_hidden_state).
- inputs/post.jsonl: [width, height, logits, pred_boxes] of the exported model (onnxruntime) on the verbatim
  pre-processing.
- expected/e2e.jsonl: the transformers object-detection pipeline (threshold 0.9, the processor's default size: shorter side
  512) per image, and pre (512x512) + ONNX + verbatim post. Detections match if they have the same label and an IoU of at
  least 0.5.
- Prints the largest difference of the port pre and post against the verbatim ones (in CPython), whether the port pre
  gives the same detections, and the onnxruntime time per call with one thread.
"""

import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402
import mlvision  # noqa: E402

import numpy as np  # noqa: E402
import torch  # noqa: E402
from transformers import YolosForObjectDetection, pipeline  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "hustvl/yolos-tiny"
SHAPE = (1, 3, 512, 512)
OUTPUTS = ["logits", "pred_boxes"]


def load_model():
    return YolosForObjectDetection.from_pretrained(MODEL, attn_implementation="eager").eval()


def export(model, example, path):
    """The stock export: the model's own input and output names, dynamic batch (the image size is fixed). The model also
    returns last_hidden_state; as optimum's object-detection export, the ONNX model keeps only logits and pred_boxes."""
    import onnx.utils
    torch.onnx.export(model, (example,), path, input_names=["pixel_values"], output_names=OUTPUTS + ["last_hidden_state"],
                      dynamic_axes={"pixel_values": {0: "batch"}, "logits": {0: "batch"}, "pred_boxes": {0: "batch"},
                                    "last_hidden_state": {0: "batch"}},
                      opset_version=17, dynamo=False)
    onnx.utils.extract_model(path, path, ["pixel_values"], OUTPUTS)


def run_onnx(session, tensor):
    """pixel_values in, [logits, pred_boxes] out as float32 bytes (as NES calls the model: batch 1)."""
    outputs = session.run(OUTPUTS, {"pixel_values": np.frombuffer(tensor, dtype=np.float32).reshape(SHAPE)})
    return [np.ascontiguousarray(output, dtype=np.float32).tobytes() for output in outputs]


def onnx_time_per_call(path, tensor, rounds=5):
    import onnxruntime
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    session = onnxruntime.InferenceSession(path, options, providers=["CPUExecutionProvider"])
    run_onnx(session, tensor)
    start = time.perf_counter()
    for _ in range(rounds):
        run_onnx(session, tensor)
    return (time.perf_counter() - start) / rounds


def iou(a, b):
    width = max(0.0, min(a[2], b[2]) - max(a[0], b[0]))
    height = max(0.0, min(a[3], b[3]) - max(a[1], b[1]))
    inter = width * height
    union = (a[2] - a[0]) * (a[3] - a[1]) + (b[2] - b[0]) * (b[3] - b[1]) - inter
    return inter / union if union > 0 else 0.0


def matched(detections, others):
    """How many detections have a detection of the same label with IoU >= 0.5 in others."""
    return sum(any(d["label"] == o["label"] and iou(d["box"], o["box"]) >= 0.5 for o in others) for d in detections)


def main():
    model = load_model()
    images = mlvision.images()
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"), [mlvision.row(image) for _, image in images])

    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")

    onnx_path = os.path.join(mlprep.model_dir("vision_yolos"), "model.onnx")
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre(*mlvision.row(images[0][1])), dtype=np.float32).copy())
    export(model, example.reshape(SHAPE), onnx_path)
    session = mlprep.onnx_session(onnx_path)
    assert [o.name for o in session.get_outputs()] == OUTPUTS
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = load_model()
    detect = pipeline("object-detection", model=MODEL)

    post_rows, expected = [], []
    pre_diff, post_diff, post_mismatches, port_e2e_mismatches = 0.0, 0.0, 0, 0
    for name, image in images:
        row = mlvision.row(image)
        width, height = image.size
        tensor = verbatim_pre.pre(*row)
        outputs = run_onnx(session, tensor)
        with torch.no_grad():
            reference = reference_model(torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(SHAPE))
        onnx_diff = max(float(np.abs(np.frombuffer(output, dtype=np.float32) - getattr(reference, n).numpy().ravel()).max())
                        for n, output in zip(OUTPUTS, outputs))
        assert onnx_diff < 5e-3, (name, onnx_diff)  # logits up to about 20 after 12 layers: float32 rounding
        post_rows.append([width, height] + [mlprep.b64(output) for output in outputs])
        result = json.loads(verbatim_post.post(width, height, *outputs))
        piped = [{"label": p["label"], "score": p["score"],
                  "box": [p["box"]["xmin"], p["box"]["ymin"], p["box"]["xmax"], p["box"]["ymax"]]}
                 for p in detect(image, threshold=0.9)]
        agrees = matched(piped, result) == len(piped) and matched(result, piped) == len(result)
        expected.append({"input": name, "size": [width, height], "pipeline": piped, "pre_onnx_post": result,
                         "agrees": agrees, "onnx_vs_torch_max_abs_diff": onnx_diff})

        port_tensor = port_pre.pre(*row)
        pre_diff = max(pre_diff, float(np.abs(np.frombuffer(port_tensor, dtype=np.float32)
                                              - np.frombuffer(tensor, dtype=np.float32)).max()))
        port_result = json.loads(port_post.post(width, height, *outputs))
        diff = mlvision.max_float_diff(result, port_result)
        if diff is None:
            post_mismatches += 1
            print("port post differs:", name)
        else:
            post_diff = max(post_diff, diff)
        # The whole port: port pre + ONNX + port post against pre + ONNX + verbatim post.
        port_e2e = json.loads(port_post.post(width, height, *run_onnx(session, port_tensor)))
        if not (matched(port_e2e, result) == len(port_e2e) and matched(result, port_e2e) == len(result)):
            port_e2e_mismatches += 1
            print("port pre + ONNX + port post detects other objects:", name)
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"{len(expected)} images, pipeline agrees on {sum(e['agrees'] for e in expected)}, "
          f"ONNX vs torch max abs diff {max(e['onnx_vs_torch_max_abs_diff'] for e in expected):.2e}")
    for e in expected:
        print(f"  {e['input']}: pipeline {sorted(d['label'] for d in e['pipeline'])}, "
              f"pre_onnx_post {sorted(d['label'] for d in e['pre_onnx_post'])}")
    print(f"port pre vs verbatim pre: max abs diff {pre_diff:.3g}")
    print(f"port post vs verbatim post: max abs diff {post_diff:.3g}, label differences on {post_mismatches} images")
    print(f"port pre + ONNX + port post: other detections on {port_e2e_mismatches} images")
    print(f"onnxruntime, 1 thread: {onnx_time_per_call(onnx_path, example.numpy().tobytes()) * 1000:.0f} ms per call, "
          f"model.onnx {os.path.getsize(onnx_path) / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
