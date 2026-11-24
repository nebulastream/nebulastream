# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-6 atol=1e-7
# ml-case: model=sklearn-adult-hgb level=port stage=post
# The threshold of a binary classifier on predict_proba (predict: ">50K" if its probability is above 0.5), with numpy.
import json

import numpy as np


def post(data):
    proba = np.frombuffer(data, dtype=np.float32)
    if float(proba[1]) > 0.5:  # NES: float() (Codon has no > for float32 and float)
        return json.dumps({"label": ">50K", "probability": float(proba[1])})
    return json.dumps({"label": "<=50K", "probability": float(proba[0])})
