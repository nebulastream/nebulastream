# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the vision_segformer case: test images, labels, ONNX export, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- inputs/pre.jsonl: the test images of tools/mlvision.py as raw RGB rows [width, height, base64].
- generated/labels_segformer_ade20k.py: config.json's id2label (150 ADE20k classes).
- Exports the model as NES's MODEL_INFERENCE takes it: one float32 input pixel_values [1, 3, 512, 512] and one float32
  output logits [1, 150, 128, 128].
- inputs/post.jsonl: [width, height, logits] of the exported model (onnxruntime) on the verbatim pre-processing.
- expected/e2e.jsonl: the transformers image-segmentation pipeline per image (labels and pixel counts of the masks), and
  pre + ONNX + verbatim post.
- Prints the differences of the port pre and post against the verbatim ones (in CPython), and the CPython time per call of
  the post UDFs and of the model (onnxruntime, one thread).
"""

import base64
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402
import mlvision  # noqa: E402

import numpy as np  # noqa: E402
import onnxruntime  # noqa: E402
import torch  # noqa: E402
from transformers import SegformerForSemanticSegmentation, pipeline  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "nvidia/segformer-b1-finetuned-ade-512-512"
SHAPE = (1, 3, 512, 512)
OUTPUT_SHAPE = (1, 150, 128, 128)


class SingleTensor(torch.nn.Module):
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        return self.model(pixel_values=x).logits


def load_model():
    return SegformerForSemanticSegmentation.from_pretrained(MODEL).eval()


def counts_diff(a, b):
    """The largest difference of the pixel count of a label (a label missing on one side counts with 0 pixels)."""
    pa = {d["label"]: d["pixels"] for d in a}
    pb = {d["label"]: d["pixels"] for d in b}
    return max(abs(pa.get(label, 0) - pb.get(label, 0)) for label in set(pa) | set(pb))


def per_call(function, rows, rounds=3):
    """Mean seconds per call of function over the rows, the best of some rounds."""
    best = float("inf")
    for _ in range(rounds):
        start = time.perf_counter()
        for row in rows:
            function(*row)
        best = min(best, (time.perf_counter() - start) / len(rows))
    return best


def main():
    model = load_model()
    mlvision.write_labels_module("labels_segformer_ade20k",
                                 [model.config.id2label[i] for i in range(len(model.config.id2label))])
    images = mlvision.images()
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"), [mlvision.row(image) for _, image in images])

    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")

    onnx_path = os.path.join(mlprep.model_dir("vision_segformer"), "model.onnx")
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre(*mlvision.row(images[0][1])), dtype=np.float32).copy())
    torch.onnx.export(SingleTensor(model), (example.reshape(SHAPE),), onnx_path, input_names=["x"], output_names=["logits"],
                      opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = SingleTensor(load_model())
    segment = pipeline("image-segmentation", model=MODEL)

    post_rows, expected = [], []
    pre_diff, post_mismatches, port_e2e_diff = 0.0, 0, 0
    for name, image in images:
        row = mlvision.row(image)
        width, height = image.size
        tensor = verbatim_pre.pre(*row)
        output = mlprep.run_onnx(session, tensor, SHAPE)
        with torch.no_grad():
            reference = reference_model(torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(SHAPE))
        assert tuple(reference.shape) == OUTPUT_SHAPE
        onnx_diff = float(np.abs(np.frombuffer(output, dtype=np.float32) - reference.numpy().ravel()).max())
        assert onnx_diff < 1e-2, (name, onnx_diff)
        post_rows.append([width, height, mlprep.b64(output)])
        result = json.loads(verbatim_post.post(width, height, output))
        piped = [{"label": p["label"], "pixels": int((np.array(p["mask"]) == 255).sum())} for p in segment(image)]
        pixel_diff = counts_diff(piped, result)
        expected.append({"input": name, "size": [width, height], "pipeline": piped, "pre_onnx_post": result,
                         "agrees": [d["label"] for d in piped] == [d["label"] for d in result],
                         "max_pixel_count_diff": pixel_diff, "onnx_vs_torch_max_abs_diff": onnx_diff})

        port_tensor = port_pre.pre(*row)
        pre_diff = max(pre_diff, float(np.abs(np.frombuffer(port_tensor, dtype=np.float32)
                                              - np.frombuffer(tensor, dtype=np.float32)).max()))
        port_result = json.loads(port_post.post(width, height, output))
        if port_result != result:
            post_mismatches += 1
            print(f"port post differs: {name}, max pixel count diff {counts_diff(port_result, result)}")
        # The whole port: port pre + ONNX + port post against pre + ONNX + verbatim post.
        port_e2e = json.loads(port_post.post(width, height, mlprep.run_onnx(session, port_tensor, SHAPE)))
        port_e2e_diff = max(port_e2e_diff, counts_diff(port_e2e, result))
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"{len(expected)} images, pipeline gives the same labels on {sum(e['agrees'] for e in expected)}, "
          f"max pixel count diff {max(e['max_pixel_count_diff'] for e in expected)}, "
          f"ONNX vs torch max abs diff {max(e['onnx_vs_torch_max_abs_diff'] for e in expected):.2e}")
    for e in expected:
        print(f"  {e['input']} {e['size']}: " + ", ".join(f"{d['label']} {d['pixels']}" for d in e["pre_onnx_post"]))
    print(f"port pre vs verbatim pre: max abs diff {pre_diff:.3g}")
    print(f"port post vs verbatim post: other results on {post_mismatches} images")
    print(f"port pre + ONNX + port post vs pre + ONNX + verbatim post: max pixel count diff {port_e2e_diff}")

    torch.set_num_threads(1)
    pre_rows = [mlvision.row(image) for _, image in images]
    rows = [(r[0], r[1], base64.b64decode(r[2]["b64"])) for r in post_rows]
    print(f"CPython, ms per call (1 torch thread): verbatim_pre {per_call(verbatim_pre.pre, pre_rows) * 1e3:.1f}, "
          f"port_pre {per_call(port_pre.pre, pre_rows) * 1e3:.1f}, verbatim_post {per_call(verbatim_post.post, rows) * 1e3:.1f}, "
          f"port_post {per_call(port_post.post, rows) * 1e3:.1f}")
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    single = onnxruntime.InferenceSession(onnx_path, options, providers=["CPUExecutionProvider"])
    x = np.frombuffer(verbatim_pre.pre(*pre_rows[0]), dtype=np.float32).reshape(SHAPE)
    print(f"onnxruntime, 1 thread: {per_call(lambda: single.run(None, {'x': x}), [()] * 3) * 1e3:.0f} ms per call, "
          f"model.onnx {os.path.getsize(onnx_path) / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
