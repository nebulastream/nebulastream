# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# ml-case: model=cardiffnlp/twitter-roberta-base-sentiment-latest level=port stage=post
# The model card's softmax, argsort ranking and id2label with numpy instead of scipy and transformers; id2label from
# config.json. The result is the pipeline's top_k=None format: [{"label", "score"}, ...], best first.
import json

import numpy as np

ID2LABEL = {0: "negative", 1: "neutral", 2: "positive"}


def softmax(x):
    exp = np.exp(x - x.max())
    return exp / exp.sum()


def post(data):
    scores = softmax(np.frombuffer(data, dtype=np.float32))
    ranking = np.argsort(scores)[::-1]
    return json.dumps([{"label": ID2LABEL[int(i)], "score": float(scores[i])} for i in ranking])
