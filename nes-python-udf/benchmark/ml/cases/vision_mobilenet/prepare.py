# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the vision_mobilenet case: test images, label module, ONNX export, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- inputs/pre.jsonl: the test images of tools/mlvision.py as raw RGB rows [width, height, base64].
- Exports the model as NES's MODEL_INFERENCE takes it: one float32 input [1, 3, 224, 224] and one float32 output [1, 1000]
  (logits).
- inputs/post.jsonl: the logits of the exported model (onnxruntime) on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: the model card code (timm transforms, torch model, softmax top 5) per image, and pre + ONNX +
  verbatim post.
- Prints the largest difference of the port pre and post against the verbatim ones (in CPython).
"""

import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402
import mlvision  # noqa: E402

import numpy as np  # noqa: E402
import timm  # noqa: E402
import torch  # noqa: E402
from timm.data import ImageNetInfo  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "mobilenetv3_small_100.lamb_in1k"
SHAPE = (1, 3, 224, 224)


def load_model():
    return timm.create_model(MODEL, pretrained=True).eval()


def model_card(model, transforms, info, img):
    """The model card's code, with the class names of ImageNetInfo."""
    with torch.no_grad():
        output = model(transforms(img).unsqueeze(0))
    top5_probabilities, top5_class_indices = torch.topk(output.softmax(dim=1) * 100, k=5)
    return [{"index": i, "label": info.index_to_description(i), "probability": p}
            for i, p in zip(top5_class_indices[0].tolist(), top5_probabilities[0].tolist())]


def main():
    model = load_model()
    info = ImageNetInfo()
    mlvision.write_labels_module("labels_timm_imagenet", [info.index_to_description(i) for i in range(info.num_classes())])
    images = mlvision.images()
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"), [mlvision.row(image) for _, image in images])

    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")

    onnx_path = os.path.join(mlprep.model_dir("vision_mobilenet"), "model.onnx")
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre(*mlvision.row(images[0][1])), dtype=np.float32).copy())
    torch.onnx.export(model, (example.reshape(SHAPE),), onnx_path, input_names=["x"], output_names=["logits"],
                      opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = load_model()
    transforms = timm.data.create_transform(**timm.data.resolve_model_data_config(reference_model), is_training=False)

    post_rows, expected = [], []
    pre_diff, post_diff, post_mismatches = 0.0, 0.0, 0
    for name, image in images:
        row = mlvision.row(image)
        tensor = verbatim_pre.pre(*row)
        logits = mlprep.run_onnx(session, tensor, SHAPE)
        with torch.no_grad():
            reference = reference_model(torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(SHAPE))
        onnx_diff = float(np.abs(np.frombuffer(logits, dtype=np.float32) - reference.numpy().ravel()).max())
        assert onnx_diff < 1e-3, (name, onnx_diff)
        post_rows.append([mlprep.b64(logits)])
        result = json.loads(verbatim_post.post(logits))
        card = model_card(reference_model, transforms, info, image)
        diff = mlvision.max_float_diff(card, result)
        agrees = diff is not None and diff < 1e-3  # probabilities in percent
        expected.append({"input": name, "size": list(image.size), "model_card": card, "pre_onnx_post": result,
                         "agrees": agrees, "onnx_vs_torch_max_abs_diff": onnx_diff})

        port_tensor = np.frombuffer(port_pre.pre(*row), dtype=np.float32)
        pre_diff = max(pre_diff, float(np.abs(port_tensor - np.frombuffer(tensor, dtype=np.float32)).max()))
        diff = mlvision.max_float_diff(result, json.loads(port_post.post(logits)))
        if diff is None:
            post_mismatches += 1
            print("port post differs:", name)
        else:
            post_diff = max(post_diff, diff)
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"{len(expected)} images, model card code agrees on {sum(e['agrees'] for e in expected)}, "
          f"ONNX vs torch max abs diff {max(e['onnx_vs_torch_max_abs_diff'] for e in expected):.2e}")
    print(f"port pre vs verbatim pre: max abs diff {pre_diff:.3g}")
    print(f"port post vs verbatim post: max abs diff {post_diff:.3g}, label differences on {post_mismatches} images")


if __name__ == "__main__":
    main()
