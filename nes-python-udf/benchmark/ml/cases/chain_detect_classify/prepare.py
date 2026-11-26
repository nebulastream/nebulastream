# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the chain_detect_classify case: YOLOS detects objects, ResNet-50 classifies the crops of the best K = 4.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- inputs/pre.jsonl: the test images of tools/mlvision.py as raw RGB rows [width, height, base64] (9 images; 8 with
  objects, coco-39769-tiny without, for the case "no crop").
- model_a.onnx: hustvl/yolos-tiny as in cases/vision_yolos (input [1, 3, 512, 512], output [1, 100, 96]).
- model_b.onnx: microsoft/resnet-50 with a batch of K inside: input [1, K * 3 * 224 * 224], reshaped to [K, 3, 224, 224];
  output [1, K * 1000] (the logits of the K crops).
- inputs/glue.jsonl: [width, height, base64, {"b64": output of model A}] (model A on the verbatim pre, onnxruntime).
- inputs/post.jsonl: [width, height, {"b64": output of model A}, {"b64": output of model B}] (model B on the verbatim glue).
- expected/e2e.jsonl: per image the reference (the model card code with torch: YOLOS at 512x512, PIL crops, transformers'
  image-classification pipeline on each crop) and pre + ONNX A + verbatim glue + ONNX B + verbatim post, and the port
  chain (port pre + ONNX A + port glue + ONNX B + port post).
- expected/query.jsonl: the port chain result of the rows of query.test, formatted as format_objects() (query.test).
- Prints ONNX against torch, the port stages against the verbatim stages (CPython), and the agreement with the reference.
"""

import base64
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402
import mlvision  # noqa: E402

import numpy as np  # noqa: E402
import torch  # noqa: E402
from PIL import Image  # noqa: E402
from transformers import ResNetForImageClassification, pipeline  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
YOLOS_CASE = os.path.join(CASE, "..", "vision_yolos")
RESNET = "microsoft/resnet-50"
K = 4
SHAPE_A = (1, 3, 512, 512)
SHAPE_B = (1, K * 3 * 224 * 224)
QUERY_IMAGES = ["coco-39769", "coco-139", "coco-724", "coco-785"]  # the rows of query.test


class ResNetBatch(torch.nn.Module):
    """One float32 input [1, K * 3 * 224 * 224] and one output [1, K * 1000]: NES's MODEL_INFERENCE takes one tuple per call,
    so the leading dimension must be 1. Inside, the K crops are a batch."""
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        return self.model(pixel_values=x.reshape(K, 3, 224, 224)).logits.reshape(1, -1)


def load_resnet():
    return ResNetForImageClassification.from_pretrained(RESNET).eval()


def format_objects(objects):
    """The result as query.test checks it: labels, scores rounded to 2 digits, boxes rounded to whole pixels."""
    return json.dumps([{"label": o["label"], "score": round(o["score"], 2), "box": [round(v) for v in o["box"]],
                        "class": o["class"], "class_score": round(o["class_score"], 2)} for o in objects])


def same_objects(a, b, box_tol=1.0, score_tol=1e-3):
    if len(a) != len(b):
        return False
    return all(x["label"] == y["label"] and x["class"] == y["class"] and abs(x["score"] - y["score"]) <= score_tol
               and abs(x["class_score"] - y["class_score"]) <= score_tol
               and max(abs(u - v) for u, v in zip(x["box"], y["box"])) <= box_tol for x, y in zip(a, b))


def main():
    yolos = mlprep.load_case_module(YOLOS_CASE, "prepare")
    images = mlvision.images()
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"), [mlvision.row(image) for _, image in images])

    stages = {name: mlprep.load_case_module(CASE, name) for name in
              ["verbatim_pre", "verbatim_glue", "verbatim_post", "port_pre", "port_glue", "port_post"]}
    models = mlprep.model_dir("chain_detect_classify")

    # Model A: YOLOS as in vision_yolos (same wrapper).
    path_a = os.path.join(models, "model_a.onnx")
    example = torch.from_numpy(np.frombuffer(stages["verbatim_pre"].pre(*mlvision.row(images[0][1])), dtype=np.float32).copy())
    torch.onnx.export(yolos.SingleTensor(yolos.load_model()), (example.reshape(SHAPE_A),), path_a, input_names=["x"],
                      output_names=["output"], opset_version=17, dynamo=False)
    # Model B: ResNet-50 with a batch of K inside.
    path_b = os.path.join(models, "model_b.onnx")
    torch.onnx.export(ResNetBatch(load_resnet()), (torch.zeros(SHAPE_B),), path_b, input_names=["x"],
                      output_names=["logits"], opset_version=17, dynamo=False)
    session_a, session_b = mlprep.onnx_session(path_a), mlprep.onnx_session(path_b)
    # The export changes the state of the traced model, so the torch references are fresh instances.
    torch_a = yolos.SingleTensor(yolos.load_model())
    torch_resnet = load_resnet()
    classify = pipeline("image-classification", model=RESNET)
    image_processor = stages["verbatim_glue"].image_processor

    glue_rows, post_rows, expected, query = [], [], [], []
    onnx_a_diff, onnx_b_diff, pre_diff, glue_diff, post_diff = 0.0, 0.0, 0.0, 0.0, 0.0
    post_mismatches, reference_agrees, port_agrees = 0, 0, 0
    for name, image in images:
        row = mlvision.row(image)
        width, height = image.size

        # Reference: the model card code with torch, crops with PIL, the classification pipeline on each crop.
        tensor = stages["verbatim_pre"].pre(*row)
        with torch.no_grad():
            reference_a = torch_a(torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(SHAPE_A))
        output_a = mlprep.run_onnx(session_a, tensor, SHAPE_A)
        onnx_a_diff = max(onnx_a_diff, float(np.abs(np.frombuffer(output_a, dtype=np.float32) - reference_a.numpy().ravel()).max()))
        outputs = stages["verbatim_glue"].YolosObjectDetectionOutput(logits=reference_a[..., :92], pred_boxes=reference_a[..., 92:])
        results = image_processor.post_process_object_detection(outputs, threshold=0.9,
                                                                target_sizes=torch.tensor([(height, width)]))[0]
        reference = []
        for i in results["scores"].argsort(descending=True, stable=True)[:K].tolist():
            box = results["boxes"][i].tolist()
            top = classify(image.crop(box), top_k=1)[0]
            reference.append({"label": stages["verbatim_post"].config.id2label[results["labels"][i].item()],
                              "score": results["scores"][i].item(), "box": box, "class": top["label"],
                              "class_score": top["score"]})

        # Verbatim chain with ONNX.
        glue_rows.append([width, height, row[2], mlprep.b64(output_a)])
        crops = stages["verbatim_glue"].glue(width, height, row[2], output_a)
        output_b = mlprep.run_onnx(session_b, crops, SHAPE_B)
        with torch.no_grad():
            reference_b = torch_resnet(pixel_values=torch.from_numpy(np.frombuffer(crops, dtype=np.float32).copy())
                                       .reshape(K, 3, 224, 224)).logits
        onnx_b_diff = max(onnx_b_diff, float(np.abs(np.frombuffer(output_b, dtype=np.float32) - reference_b.numpy().ravel()).max()))
        post_rows.append([width, height, mlprep.b64(output_a), mlprep.b64(output_b)])
        result = json.loads(stages["verbatim_post"].post(width, height, output_a, output_b))
        agrees = same_objects(reference, result, box_tol=0.05, score_tol=2e-3)
        reference_agrees += agrees

        # Port stages against verbatim stages on the same inputs.
        port_tensor = stages["port_pre"].pre(*row)
        pre_diff = max(pre_diff, float(np.abs(np.frombuffer(port_tensor, dtype=np.float32)
                                              - np.frombuffer(tensor, dtype=np.float32)).max()))
        port_crops = stages["port_glue"].glue(width, height, row[2], output_a)
        glue_diff = max(glue_diff, float(np.abs(np.frombuffer(port_crops, dtype=np.float32)
                                                - np.frombuffer(crops, dtype=np.float32)).max()))
        diff = mlvision.max_float_diff(result, json.loads(stages["port_post"].post(width, height, output_a, output_b)))
        if diff is None:
            post_mismatches += 1
            print("port post differs:", name)
        else:
            post_diff = max(post_diff, diff)

        # The whole port chain.
        port_a = mlprep.run_onnx(session_a, port_tensor, SHAPE_A)
        port_b = mlprep.run_onnx(session_b, stages["port_glue"].glue(width, height, row[2], port_a), SHAPE_B)
        port_result = json.loads(stages["port_post"].post(width, height, port_a, port_b))
        port_same = same_objects(result, port_result)
        port_agrees += port_same
        if not port_same:
            print("port chain differs:", name)
        expected.append({"input": name, "size": [width, height], "reference": reference, "pre_onnx_glue_onnx_post": result,
                         "agrees": agrees, "port_chain": port_result, "port_chain_agrees": port_same})
        if name in QUERY_IMAGES:
            query.append({"input": name, "row": [width, height], "formatted": format_objects(port_result)})

    mlprep.write_rows(os.path.join(CASE, "inputs/glue.jsonl"), glue_rows)
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    mlprep.write_rows(os.path.join(CASE, "expected/query.jsonl"), query)
    write_query_data(images)
    print(f"ONNX vs torch: model A max abs diff {onnx_a_diff:.2e}, model B (batch of {K}) max abs diff {onnx_b_diff:.2e}")
    print(f"{len(expected)} images, reference (torch + PIL crops + classification pipeline) agrees on {reference_agrees}")
    for e in expected:
        print(f"  {e['input']}: {[(o['label'], o['class'], round(o['class_score'], 3)) for o in e['pre_onnx_glue_onnx_post']]}"
              + ("" if e["agrees"] else f"  reference {[(o['label'], o['class'], round(o['class_score'], 3)) for o in e['reference']]}"))
    print(f"port pre vs verbatim pre: max abs diff {pre_diff:.3g}")
    print(f"port glue vs verbatim glue: max abs diff {glue_diff:.3g}")
    print(f"port post vs verbatim post: max abs diff {post_diff:.3g}, label differences on {post_mismatches} images")
    print(f"port chain (port pre + ONNX A + port glue + ONNX B + port post): same objects on {port_agrees} of {len(expected)}")
    for q in query:
        print(f"  query {q['input']}: {q['formatted']}")


def write_query_data(images):
    """query.csv: the rows of query.test (width, height, base64 of the raw RGB pixels)."""
    with open(os.path.join(CASE, "query.csv"), "w", encoding="ascii") as file:
        for name, image in images:
            if name in QUERY_IMAGES:
                width, height, data = mlvision.row(image)
                file.write(f"{width},{height},{data}\n")


if __name__ == "__main__":
    main()
