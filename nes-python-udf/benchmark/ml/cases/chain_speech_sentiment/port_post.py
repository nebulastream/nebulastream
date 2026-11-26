# codon-fuzz: entry=post args=BYTES,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# ml-case: model=distilbert/distilbert-base-uncased-finetuned-sst-2-english level=port stage=post
# Chain stage 3 of 3 (after model B): the code of cases/text_sst2/port_post.py (softmax, argmax, id2label from
# config.json, with numpy instead of torch), plus the transcript (the glue's transcribe() result) in the result.
import json

import numpy as np

ID2LABEL = {0: "NEGATIVE", 1: "POSITIVE"}


def post(data, transcript):
    logits = np.frombuffer(data, dtype=np.float32)
    exp = np.exp(logits - logits.max())
    scores = exp / exp.sum()
    predicted_class_id = int(scores.argmax())
    return json.dumps({"label": ID2LABEL[predicted_class_id], "score": float(scores[predicted_class_id]),
                       "transcript": transcript})
