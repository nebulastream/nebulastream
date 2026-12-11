# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Exports the image path of OWLv2 (google/owlv2-base-patch16-ensemble) to a StableHLO module for NES ('TPU' AS DEVICE), and writes
reference inputs and outputs of the HF model in PyTorch eager mode.

Model: pixel_values f32[1,3,960,960] (processed by Owlv2Processor), query_embeds f32[1,Q,512] (from the text encoder, see below)
    -> boxes f32[1,3600,4] (cx, cy, w, h in [0, 1]), logits f32[1,3600,Q], objectness f32[1,3600].
Usage: see README.md. Writes owlv2_base.mlir, input.csv (for NES) and the reference .f32 files into <out dir>.
"""
import sys, pathlib, urllib.request, io
import numpy as np
import torch
from PIL import Image
from transformers import Owlv2ForObjectDetection, Owlv2Processor

MODEL = "google/owlv2-base-patch16-ensemble"
QUERIES = ["a photo of a cat", "a photo of a remote control", "a photo of a dog", "a photo of a ball"]
IMAGE = "http://images.cocodataset.org/val2017/000000039769.jpg"  # two cats and two remotes on a sofa

out = pathlib.Path(sys.argv[1]); out.mkdir(parents=True, exist_ok=True)
model = Owlv2ForObjectDetection.from_pretrained(MODEL).eval()
processor = Owlv2Processor.from_pretrained(MODEL)
image = Image.open(io.BytesIO(urllib.request.urlopen(IMAGE).read())).convert("RGB")
inputs = processor(text=[QUERIES], images=image, return_tensors="pt")

with torch.no_grad():
    reference = model(**inputs)
    query_embeds, _, _ = model.image_text_embedder(input_ids=inputs["input_ids"], pixel_values=inputs["pixel_values"],
                                                   attention_mask=inputs["attention_mask"])
    query_embeds = query_embeds.reshape(1, len(QUERIES), -1)


class Detector(torch.nn.Module):
    def __init__(self, owl):
        super().__init__()
        self.owl = owl

    def forward(self, pixel_values, query_embeds):
        feature_map = self.owl.image_embedder(pixel_values=pixel_values)[0]
        b, h, w, d = feature_map.shape
        feats = feature_map.reshape(b, h * w, d)
        mask = torch.ones(query_embeds.shape[:2], dtype=torch.bool)
        logits, _ = self.owl.class_predictor(feats, query_embeds, mask)
        objectness = self.owl.objectness_predictor(feats)
        boxes = self.owl.box_predictor(feats, feature_map)
        return boxes, logits, objectness


detector = Detector(model).eval()
pixel_values = inputs["pixel_values"].contiguous()
with torch.no_grad():
    boxes, logits, objectness = detector(pixel_values, query_embeds)
print("wrapper vs HF: boxes", float((boxes - reference.pred_boxes).abs().max()),
      "logits", float((logits - reference.logits).abs().max()),
      "objectness", float((objectness - reference.objectness_logits).abs().max()))


def tensor_types(signature):
    """The tensor types in a part of a signature, outside of attributes."""
    import re
    return re.findall(r"tensor<[^>]*>", signature)


def hex_constant(array, mlir_type):
    element = mlir_type[len("tensor<"):-1].split("x")[-1]
    if element == "i1":
        import json
        return f"stablehlo.constant dense<{json.dumps(np.asarray(array).astype(bool).tolist())}> : {mlir_type}"
    dtype = {"f32": "<f4", "f64": "<f8", "f16": "<f2", "i64": "<i8", "i32": "<i4", "i8": "i1", "ui8": "u1"}[element]
    data = np.ascontiguousarray(np.asarray(array).astype(dtype))
    return f'stablehlo.constant dense<"0x{data.tobytes().hex().upper()}"> : {mlir_type}'


def bake_weights(shlo):
    """torch_xla passes the weights to @main as arguments (with the real inputs). NES passes only the real inputs, so this renames the
    exported @main and adds a @main that takes the real inputs and passes the weights as constants."""
    bundle = shlo._bundle
    function = next(f for f in bundle.stablehlo_funcs if f.meta.name == "forward")
    text = shlo.get_stablehlo_text("forward")
    start = text.index("func.func @main(")
    arrow = text.index("->", start)
    body = text.index("{", arrow)
    argument_types = tensor_types(text[start:arrow])
    result_types = tensor_types(text[arrow:body])
    locations = function.meta.input_locations
    assert len(locations) == len(argument_types), (len(locations), len(argument_types))
    inputs = sorted((location.position, index) for index, location in enumerate(locations) if location.type_.name == "INPUT_ARG")
    lines, operands = [], []
    for index, (location, mlir_type) in enumerate(zip(locations, argument_types)):
        kind = location.type_.name
        if kind == "INPUT_ARG":
            operands.append(f"%input{location.position}")
            continue
        value = bundle.state_dict[location.name] if kind == "PARAMETER" else bundle.additional_constants[location.position]
        if hasattr(value, "detach"):
            value = value.detach().cpu().numpy()
        lines.append(f"    %w{index} = {hex_constant(value, mlir_type)}")
        operands.append(f"%w{index}")
    parameters = ", ".join(f"%input{position}: {argument_types[index]}" for position, index in inputs)
    results = ", ".join(result_types)
    call = (f"    %r:{len(result_types)} = func.call @forward_with_weights({', '.join(operands)}) : "
            f"({', '.join(argument_types)}) -> ({results})")
    ret = f"    return {', '.join(f'%r#{i}' for i in range(len(result_types)))} : {results}"
    main = "\n".join([f"  func.func public @main({parameters}) -> ({results}) {{", *lines, call, ret, "  }"])
    text = text[:start] + "func.func private @forward_with_weights(" + text[start + len("func.func @main("):]
    end = text.rstrip().rindex("}")
    return text[:end] + main + "\n}\n"


from torch.export import export
from torch_xla.stablehlo import exported_program_to_stablehlo, StableHLOExportOptions
with torch.no_grad():
    program = export(detector, (pixel_values, query_embeds.contiguous()))
shlo = exported_program_to_stablehlo(program, StableHLOExportOptions())
text = bake_weights(shlo)
(out / "owlv2_base.mlir").write_text(text)
for name, tensor in [("pixel_values", pixel_values), ("query_embeds", query_embeds), ("boxes", boxes), ("logits", logits),
                     ("objectness", objectness)]:
    np.ascontiguousarray(tensor.numpy(), dtype=np.float32).tofile(out / f"{name}.f32")
# The input of NES: one CSV row with the image and the query embeddings, each the base64 of its raw f32 bytes.
import base64
(out / "input.csv").write_text(base64.b64encode((out / "pixel_values.f32").read_bytes()).decode() + ","
                               + base64.b64encode((out / "query_embeds.f32").read_bytes()).decode() + "\n")
print("written", out / "owlv2_base.mlir", len(text) // 1_000_000, "MB, and", out / "input.csv")
