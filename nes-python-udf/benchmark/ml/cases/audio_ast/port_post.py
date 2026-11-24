# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=MIT/ast-finetuned-audioset-10-10-0.4593 level=port stage=post
# The pipeline's sigmoid and top-5 with numpy instead of torch; id2label from config.json as a generated module
# (generated/labels_audioset.py, made by prepare.py).
import json

import numpy as np

from labels_audioset import VOCAB

LABELS = VOCAB.split("\n")
TOP_K = 5


def post(data):
    logits = np.frombuffer(data, dtype=np.float32)
    probs = 1.0 / (1.0 + np.exp(-logits))
    ids = np.argsort(-probs)[:TOP_K]
    return json.dumps([{"score": float(probs[i]), "label": LABELS[int(i)]} for i in ids])
