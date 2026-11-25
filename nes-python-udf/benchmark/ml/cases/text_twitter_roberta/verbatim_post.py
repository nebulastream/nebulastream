# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=cardiffnlp/twitter-roberta-base-sentiment-latest level=verbatim stage=post
# Source: model card (https://huggingface.co/cardiffnlp/twitter-roberta-base-sentiment-latest), "Full classification
# example": scores = softmax(scores) (scipy), ranking = np.argsort(scores)[::-1], config.id2label[ranking[i]].
# Wrapper: the logits arrive as float32 bytes; instead of printing the ranking, the result is the ranking as JSON in the
# format of the text-classification pipeline with top_k=None: [{"label", "score"}, ...], best first.
import json

import numpy as np
from scipy.special import softmax

MODEL = f"cardiffnlp/twitter-roberta-base-sentiment-latest"
ID2LABEL = {0: "negative", 1: "neutral", 2: "positive"}  # Wrapper: config.json's id2label as a global


class Config:  # Wrapper: model.config without loading config.json (a UDF reads no files)
    def __init__(self, id2label):
        self.id2label = id2label


config = Config(ID2LABEL)  # Wrapper


def post(data):
    scores = np.frombuffer(data, dtype=np.float32).copy()  # Wrapper: was scores = output[0][0].detach().numpy()
    scores = softmax(scores)
    ranking = np.argsort(scores)
    ranking = ranking[::-1]
    result = []  # Wrapper
    for i in range(scores.shape[0]):
        l = config.id2label[ranking[i]]
        s = scores[ranking[i]]
        result.append({"label": l, "score": float(s)})  # Wrapper: was print(f"{i+1}) {l} {np.round(float(s), 4)}")
    return json.dumps(result)  # Wrapper
