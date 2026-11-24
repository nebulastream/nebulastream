# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-6 atol=1e-7
# ml-case: model=sklearn-titanic-logreg level=port stage=post
# predict's argmax over predict_proba and the label, with numpy; classes_ of the fitted pipeline are "0" (died), "1" (survived).
import json

import numpy as np

LABELS = ["died", "survived"]


def post(data):
    proba = np.frombuffer(data, dtype=np.float32)
    index = int(proba.argmax())
    return json.dumps({"label": LABELS[index], "probability": float(proba[index])})
