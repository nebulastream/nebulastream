# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the vision_depth case: test images, ONNX export, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- inputs/pre.jsonl: the test images of tools/mlvision.py as raw RGB rows [width, height, base64].
- Exports the model as NES's MODEL_INFERENCE takes it: one float32 input pixel_values [1, 3, 518, 518] (the fixed size of
  verbatim_pre.py) and one float32 output predicted_depth [1, 518, 518].
- inputs/post.jsonl: [width, height, predicted_depth] of the exported model (onnxruntime) on the verbatim pre-processing.
- expected/e2e.jsonl: per image, the transformers depth-estimation pipeline (default size: aspect ratio kept) against
  pre (518x518) + ONNX + verbatim post: correlation of the depth maps, and the mean difference of the pipeline's
  normalized "depth" images (in uint8 levels). The depth maps themselves are not stored (they are large).
- Prints the differences of the port pre and post against the verbatim ones (in CPython), and the CPython time per call of
  the UDFs and of the model (onnxruntime, one thread).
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
from transformers import AutoModelForDepthEstimation, pipeline  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "depth-anything/Depth-Anything-V2-Small-hf"
SHAPE = (1, 3, 518, 518)
OUTPUT_SHAPE = (1, 518, 518)


class SingleTensor(torch.nn.Module):
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        return self.model(pixel_values=x).predicted_depth


def load_model():
    return AutoModelForDepthEstimation.from_pretrained(MODEL).eval()


def normalized(depth):
    """The pipeline's "depth" image: the depth scaled to [0, 1], times 255, as uint8."""
    depth = (depth - depth.min()) / (depth.max() - depth.min())
    return (depth * 255).astype("uint8")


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
    images = mlvision.images()
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"), [mlvision.row(image) for _, image in images])

    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")

    onnx_path = os.path.join(mlprep.model_dir("vision_depth"), "model.onnx")
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre(*mlvision.row(images[0][1])), dtype=np.float32).copy())
    torch.onnx.export(SingleTensor(model), (example.reshape(SHAPE),), onnx_path, input_names=["x"],
                      output_names=["predicted_depth"], opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = SingleTensor(load_model())
    estimate = pipeline("depth-estimation", model=MODEL)

    post_rows, expected = [], []
    pre_diff, post_diff, post_rel, port_e2e_diff, port_e2e_levels = 0.0, 0.0, 0.0, 0.0, 0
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
        result = np.frombuffer(verbatim_post.post(width, height, output), dtype=np.float32).reshape(height, width)
        piped = estimate(image)
        piped_depth = piped["predicted_depth"].numpy().reshape(height, width)
        expected.append({"input": name, "size": [width, height],
                         "pipeline_depth_range": [float(piped_depth.min()), float(piped_depth.max())],
                         "pre_onnx_post_depth_range": [float(result.min()), float(result.max())],
                         "correlation": float(np.corrcoef(piped_depth.ravel(), result.ravel())[0, 1]),
                         "depth_image_mean_abs_diff": float(np.abs(np.array(piped["depth"], dtype=np.float64)
                                                                   - normalized(result)).mean()),
                         "onnx_vs_torch_max_abs_diff": onnx_diff})

        port_tensor = port_pre.pre(*row)
        pre_diff = max(pre_diff, float(np.abs(np.frombuffer(port_tensor, dtype=np.float32)
                                              - np.frombuffer(tensor, dtype=np.float32)).max()))
        port_result = np.frombuffer(port_post.post(width, height, output), dtype=np.float32).reshape(height, width)
        diff = np.abs(port_result - result)
        post_diff = max(post_diff, float(diff.max()))
        post_rel = max(post_rel, float((diff / np.maximum(np.abs(result), 1.0)).max()))
        # The whole port: port pre + ONNX + port post against pre + ONNX + verbatim post.
        port_e2e = np.frombuffer(port_post.post(width, height, mlprep.run_onnx(session, port_tensor, SHAPE)),
                                 dtype=np.float32).reshape(height, width)
        port_e2e_diff = max(port_e2e_diff, float(np.abs(port_e2e - result).max() / (result.max() - result.min())))
        port_e2e_levels = max(port_e2e_levels, int(np.abs(normalized(port_e2e).astype(int) - normalized(result)).max()))
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"{len(expected)} images, ONNX vs torch max abs diff {max(e['onnx_vs_torch_max_abs_diff'] for e in expected):.2e}")
    for e in expected:
        print(f"  {e['input']} {e['size']}: pipeline vs pre + ONNX + post: correlation {e['correlation']:.4f}, "
              f"depth image mean abs diff {e['depth_image_mean_abs_diff']:.2f} levels, depth range "
              f"{e['pipeline_depth_range'][0]:.2f}..{e['pipeline_depth_range'][1]:.2f} vs "
              f"{e['pre_onnx_post_depth_range'][0]:.2f}..{e['pre_onnx_post_depth_range'][1]:.2f}")
    print(f"port pre vs verbatim pre: max abs diff {pre_diff:.3g}")
    print(f"port post vs verbatim post: max abs diff {post_diff:.3g}, max diff relative to max(|depth|, 1) {post_rel:.3g}")
    print(f"port pre + ONNX + port post vs pre + ONNX + verbatim post: max abs diff {port_e2e_diff:.3g} of the depth range, "
          f"max {port_e2e_levels} levels in the depth image")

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
    print(json.dumps({"post_rows_mb": sum(len(r[2]) for r in rows) / 1e6}))


if __name__ == "__main__":
    main()
