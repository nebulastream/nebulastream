# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# ml-case: model=MoritzLaurer/deberta-v3-base-zeroshot-v2.0 level=port stage=post
# The zero-shot-classification pipeline's postprocess() with multi_label=False (the model card's call): the softmax of
# the entailment logits over the candidate labels, labels and scores best first. ENTAILMENT_ID from config.json's
# label2id. The result is the pipeline's dict without "sequence".
import json

import numpy as np

CANDIDATE_LABELS = ["politics", "economy", "entertainment", "environment", "sports"]
ENTAILMENT_ID = 0


def post(data):
    logits = np.frombuffer(data, dtype=np.float32).reshape(len(CANDIDATE_LABELS), -1)
    entail = np.exp(logits[:, ENTAILMENT_ID])
    scores = entail / entail.sum()
    ranking = np.argsort(scores)[::-1]
    return json.dumps({"labels": [CANDIDATE_LABELS[i] for i in ranking], "scores": [float(scores[i]) for i in ranking]})
