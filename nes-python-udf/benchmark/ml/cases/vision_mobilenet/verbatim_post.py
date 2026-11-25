# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=timm/mobilenetv3_small_100.lamb_in1k level=verbatim stage=post
# Source: model card (https://huggingface.co/timm/mobilenetv3_small_100.lamb_in1k), "Image Classification":
#   top5_probabilities, top5_class_indices = torch.topk(output.softmax(dim=1) * 100, k=5)
# and the class names of timm's ImageNetInfo (timm.data.ImageNetInfo().index_to_description, timm documentation).
# Wrapper: the logits [1, 1000] arrive as float32 bytes; the result is JSON.
import json

import torch
from timm.data import ImageNetInfo

info = ImageNetInfo()


def post(data):
    output = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1)  # Wrapper
    top5_probabilities, top5_class_indices = torch.topk(output.softmax(dim=1) * 100, k=5)
    return json.dumps([{"index": i, "label": info.index_to_description(i), "probability": p}  # Wrapper
                       for i, p in zip(top5_class_indices[0].tolist(), top5_probabilities[0].tolist())])
