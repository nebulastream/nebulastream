# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the vision_detr case: test images, label module, ONNX export, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- inputs/pre.jsonl: the test images of tools/mlvision.py as raw RGB rows [width, height, base64].
- generated/labels_detr_coco.py: config.id2label (91 labels, label i is line i).
- Exports DetrForObjectDetection as a stock export (as optimum exports it for object-detection, no wrapper for NES):
  inputs pixel_values float32 [batch, 3, 800, 800] and pixel_mask int64 [batch, 800, 800] (the fixed size of
  verbatim_pre.py), outputs logits float32 [batch, 100, 92] and pred_boxes float32 [batch, 100, 4]. As optimum does, the
  export keeps only these two outputs of the model (not last_hidden_state and encoder_last_hidden_state).
- inputs/post.jsonl: [width, height, logits, pred_boxes] of the exported model (onnxruntime) on the verbatim
  pre-processing.
- expected/e2e.jsonl: the model card code (processor with its default size: shorter side 800, longer side at most 1333;
  threshold 0.9) per image, and pre (fit into 800x800, padded) + ONNX + verbatim post. Detections match if they have the
  same label and an IoU of at least 0.5.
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
from transformers import DetrForObjectDetection, DetrImageProcessor  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "facebook/detr-resnet-50"
REVISION = "no_timm"
SIZE = 800
OUTPUTS = ["logits", "pred_boxes"]


def load_model():
    return DetrForObjectDetection.from_pretrained(MODEL, revision=REVISION).eval()


def as_tensors(pixel_values, pixel_mask):
    return (torch.from_numpy(np.frombuffer(pixel_values, dtype=np.float32).copy()).reshape(1, 3, SIZE, SIZE),
            torch.from_numpy(np.frombuffer(pixel_mask, dtype=np.int64).copy()).reshape(1, SIZE, SIZE))


def export(model, example, path):
    """The stock export: the model's own input and output names, dynamic batch (the image size is fixed). The model also
    returns last_hidden_state and encoder_last_hidden_state; as optimum's object-detection export, the ONNX model keeps
    only logits and pred_boxes."""
    import onnx.utils
    extra = ["last_hidden_state", "encoder_last_hidden_state"]
    torch.onnx.export(model, example, path, input_names=["pixel_values", "pixel_mask"], output_names=OUTPUTS + extra,
                      dynamic_axes={name: {0: "batch"} for name in ["pixel_values", "pixel_mask"] + OUTPUTS + extra},
                      opset_version=17, dynamo=False)
    onnx.utils.extract_model(path, path, ["pixel_values", "pixel_mask"], OUTPUTS)


def run_onnx(session, pixel_values, pixel_mask):
    """pixel_values and pixel_mask in, [logits, pred_boxes] out as float32 bytes (as NES calls the model: batch 1)."""
    feed = {"pixel_values": np.frombuffer(pixel_values, dtype=np.float32).reshape(1, 3, SIZE, SIZE),
            "pixel_mask": np.frombuffer(pixel_mask, dtype=np.int64).reshape(1, SIZE, SIZE)}
    return [np.ascontiguousarray(output, dtype=np.float32).tobytes() for output in session.run(OUTPUTS, feed)]


def iou(a, b):
    width = max(0.0, min(a[2], b[2]) - max(a[0], b[0]))
    height = max(0.0, min(a[3], b[3]) - max(a[1], b[1]))
    inter = width * height
    union = (a[2] - a[0]) * (a[3] - a[1]) + (b[2] - b[0]) * (b[3] - b[1]) - inter
    return inter / union if union > 0 else 0.0


def matched(detections, others):
    """How many detections have a detection of the same label with IoU >= 0.5 in others."""
    return sum(any(d["label"] == o["label"] and iou(d["box"], o["box"]) >= 0.5 for o in others) for d in detections)


def same(a, b):
    return matched(a, b) == len(a) and matched(b, a) == len(b)


def model_card(model, processor, image):
    """The model card's code: detections with score > 0.9 at the processor's default size."""
    inputs = processor(images=image, return_tensors="pt")
    with torch.no_grad():
        outputs = model(**inputs)
    target_sizes = torch.tensor([image.size[::-1]])
    results = processor.post_process_object_detection(outputs, target_sizes=target_sizes, threshold=0.9)[0]
    return [{"label": model.config.id2label[label.item()], "score": score.item(), "box": box.tolist()}
            for score, label, box in zip(results["scores"], results["labels"], results["boxes"])]


def onnx_time_per_call(path, pixel_values, pixel_mask, rounds=5):
    import onnxruntime
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    session = onnxruntime.InferenceSession(path, options, providers=["CPUExecutionProvider"])
    run_onnx(session, pixel_values, pixel_mask)
    start = time.perf_counter()
    for _ in range(rounds):
        run_onnx(session, pixel_values, pixel_mask)
    return (time.perf_counter() - start) / rounds


def main():
    model = load_model()
    processor = DetrImageProcessor.from_pretrained(MODEL, revision=REVISION)
    id2label = model.config.id2label
    mlvision.write_labels_module("labels_detr_coco", [id2label[i] for i in range(len(id2label))])
    images = mlvision.images()
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"), [mlvision.row(image) for _, image in images])

    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")

    onnx_path = os.path.join(mlprep.model_dir("vision_detr"), "model.onnx")
    example = (verbatim_pre.pre(*mlvision.row(images[0][1])), verbatim_pre.mask(*mlvision.row(images[0][1])))
    export(model, as_tensors(*example), onnx_path)
    session = mlprep.onnx_session(onnx_path)
    assert [o.name for o in session.get_outputs()] == OUTPUTS
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = load_model()

    post_rows, expected = [], []
    pre_diff, post_diff, post_mismatches, port_e2e_mismatches, mask_mismatches = 0.0, 0.0, 0, 0, 0
    for name, image in images:
        row = mlvision.row(image)
        width, height = image.size
        tensor, mask = verbatim_pre.pre(*row), verbatim_pre.mask(*row)
        outputs = run_onnx(session, tensor, mask)
        with torch.no_grad():
            pixel_values, pixel_mask = as_tensors(tensor, mask)
            torch_output = reference_model(pixel_values=pixel_values, pixel_mask=pixel_mask)
        onnx_diff = max(float(np.abs(np.frombuffer(output, dtype=np.float32) - getattr(torch_output, n).numpy().ravel()).max())
                        for n, output in zip(OUTPUTS, outputs))
        assert onnx_diff < 5e-3, (name, onnx_diff)
        post_rows.append([width, height] + [mlprep.b64(output) for output in outputs])
        result = json.loads(verbatim_post.post(width, height, *outputs))
        card = model_card(reference_model, processor, image)
        expected.append({"input": name, "size": [width, height], "model_card": card, "pre_onnx_post": result,
                         "agrees": same(card, result), "onnx_vs_torch_max_abs_diff": onnx_diff})

        port_tensor, port_mask = port_pre.pre(*row), port_pre.mask(*row)
        pre_diff = max(pre_diff, float(np.abs(np.frombuffer(port_tensor, dtype=np.float32)
                                              - np.frombuffer(tensor, dtype=np.float32)).max()))
        mask_mismatches += port_mask != mask
        diff = mlvision.max_float_diff(result, json.loads(port_post.post(width, height, *outputs)))
        if diff is None:
            post_mismatches += 1
            print("port post differs:", name)
        else:
            post_diff = max(post_diff, diff)
        # The whole port: port pre + ONNX + port post against pre + ONNX + verbatim post.
        port_e2e = json.loads(port_post.post(width, height, *run_onnx(session, port_tensor, port_mask)))
        if not same(port_e2e, result):
            port_e2e_mismatches += 1
            print("port pre + ONNX + port post detects other objects:", name)
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"{len(expected)} images, model card code agrees on {sum(e['agrees'] for e in expected)}, "
          f"ONNX vs torch max abs diff {max(e['onnx_vs_torch_max_abs_diff'] for e in expected):.2e}")
    for e in expected:
        print(f"  {e['input']}: model card {sorted(d['label'] for d in e['model_card'])}, "
              f"pre_onnx_post {sorted(d['label'] for d in e['pre_onnx_post'])}")
    print(f"port pre vs verbatim pre: max abs diff {pre_diff:.3g}; port mask differs on {mask_mismatches} images")
    print(f"port post vs verbatim post: max abs diff {post_diff:.3g}, label differences on {post_mismatches} images")
    print(f"port pre + ONNX + port post: other detections on {port_e2e_mismatches} images")
    print(f"onnxruntime, 1 thread: {onnx_time_per_call(onnx_path, *example) * 1000:.0f} ms per call, "
          f"model.onnx {os.path.getsize(onnx_path) / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
