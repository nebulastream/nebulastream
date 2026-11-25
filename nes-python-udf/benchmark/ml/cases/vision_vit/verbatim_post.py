# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=google/vit-base-patch16-224 level=verbatim stage=post
# Source: model card, "How to use":
#   logits = outputs.logits
#   predicted_class_idx = logits.argmax(-1).item()
#   print("Predicted class:", model.config.id2label[predicted_class_idx])
# and the top 5 of transformers' image-classification pipeline (softmax of the logits, topk).
# Wrapper: the logits [1, 1000] arrive as float32 bytes; the result is JSON.
import json

import torch
from transformers import AutoConfig

config = AutoConfig.from_pretrained('google/vit-base-patch16-224')


def post(data):
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1)  # Wrapper
    predicted_class_idx = logits.argmax(-1).item()
    scores, ids = logits.softmax(-1)[0].topk(5)
    top5 = [{"label": config.id2label[i], "score": s} for s, i in zip(scores.tolist(), ids.tolist())]
    return json.dumps({"label": config.id2label[predicted_class_idx], "top5": top5})  # Wrapper
