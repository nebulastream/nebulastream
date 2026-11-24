# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=google/vit-base-patch16-224 level=port stage=post
# The model card's argmax and id2label, and the pipeline's softmax top 5, with numpy instead of torch; the labels are
# config.json's id2label as a module (generated/labels_vit_imagenet.py, made by prepare.py).
import json

import numpy as np

from labels_vit_imagenet import LABELS

ID2LABEL = LABELS.split("\n")


def post(data):
    logits = np.frombuffer(data, dtype=np.float32)
    exp = np.exp(logits - logits.max())
    scores = exp / exp.sum()
    predicted_class_idx = int(logits.argmax())
    top5 = [{"label": ID2LABEL[int(i)], "score": float(scores[i])} for i in np.argsort(-scores)[:5]]
    return json.dumps({"label": ID2LABEL[predicted_class_idx], "top5": top5})
