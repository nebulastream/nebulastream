# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# ml-case: model=unitary/toxic-bert level=port stage=post
# The text-classification pipeline's postprocess with top_k=None and function_to_apply="sigmoid", with numpy instead of
# torch: a sigmoid per label, all labels sorted by score (highest first); id2label from config.json.
import json

import numpy as np

ID2LABEL = {0: "toxic", 1: "severe_toxic", 2: "obscene", 3: "threat", 4: "insult", 5: "identity_hate"}


def post(data):
    logits = np.frombuffer(data, dtype=np.float32)
    scores = 1.0 / (1.0 + np.exp(-logits))
    dict_scores = [{"label": ID2LABEL[i], "score": float(score)} for i, score in enumerate(scores)]
    dict_scores.sort(key=lambda x: x["score"], reverse=True)
    return json.dumps(dict_scores)
