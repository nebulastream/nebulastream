# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# ml-case: model=distilbert/distilbert-base-uncased-finetuned-sst-2-english level=port stage=post
# The model card's argmax and label, and the pipeline's softmax score, with numpy instead of torch; id2label from config.json.
import json

import numpy as np

ID2LABEL = {0: "NEGATIVE", 1: "POSITIVE"}


def post(data):
    logits = np.frombuffer(data, dtype=np.float32)
    exp = np.exp(logits - logits.max())
    scores = exp / exp.sum()
    predicted_class_id = int(scores.argmax())
    return json.dumps({"label": ID2LABEL[predicted_class_id], "score": float(scores[predicted_class_id])})
