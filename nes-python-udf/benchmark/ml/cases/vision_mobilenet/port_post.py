# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=timm/mobilenetv3_small_100.lamb_in1k level=port stage=post
# The model card's softmax top 5 (in percent) with numpy instead of torch; the class names of timm's ImageNetInfo as a
# module (generated/labels_timm_imagenet.py, made by prepare.py).
import json

import numpy as np

from labels_timm_imagenet import LABELS

DESCRIPTIONS = LABELS.split("\n")


def post(data):
    output = np.frombuffer(data, dtype=np.float32)
    exp = np.exp(output - output.max())
    probabilities = exp / exp.sum() * 100
    top5_class_indices = np.argsort(-probabilities)[:5]
    return json.dumps([{"index": int(i), "label": DESCRIPTIONS[int(i)], "probability": float(probabilities[i])}
                       for i in top5_class_indices])
