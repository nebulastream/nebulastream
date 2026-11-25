# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=distilbert/distilbert-base-uncased-finetuned-sst-2-english level=verbatim stage=post
# Source: model card, "How to Get Started":
#   with torch.no_grad(): logits = model(**inputs).logits
#   predicted_class_id = logits.argmax().item(); model.config.id2label[predicted_class_id]
# and the score of transformers' text-classification pipeline (softmax of the logits).
# Wrapper: the logits arrive as float32 bytes; the result is the pipeline's {"label", "score"} as JSON.
import json

import torch

ID2LABEL = {0: "NEGATIVE", 1: "POSITIVE"}  # Wrapper: config.json's id2label as a global


class Config:  # Wrapper: model.config without loading config.json (a UDF reads no files)
    def __init__(self, id2label):
        self.id2label = id2label


config = Config(ID2LABEL)  # Wrapper


def post(data):
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1)  # Wrapper
    predicted_class_id = logits.argmax().item()
    score = torch.softmax(logits, dim=-1)[0, predicted_class_id].item()
    return json.dumps({"label": config.id2label[predicted_class_id], "score": score})  # Wrapper
