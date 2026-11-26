# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# ml-case: model=cross-encoder/ms-marco-MiniLM-L6-v2 level=port stage=post
# CrossEncoder.predict's score with numpy instead of torch: the activation of this model is Identity, so the score is the
# raw logit.
import json

import numpy as np


def post(data):
    logits = np.frombuffer(data, dtype=np.float32)
    return json.dumps(float(logits[0]))
