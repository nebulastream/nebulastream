# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3]]
# The steps of vision_vit post on 1000 float32 logits (for bench timing): 0 softmax, 1 full argsort (topk in the shim),
# 2 argpartition, 3 json.dumps of 5 entries.
import json

import numpy as np

LOGITS = (np.arange(1000, dtype=np.float32) * np.float32(0.37)) % np.float32(11.0)


def f(op):
    if op == 0:
        e = np.exp(LOGITS - LOGITS.max())
        return str(float((e / e.sum())[0]))
    if op == 1:
        return str(int(np.argsort(-LOGITS, kind="stable")[:5][0]))
    if op == 2:
        return str(int(np.argpartition(-LOGITS, 5)[:5][0]))
    return json.dumps([{"label": "tench, Tinca tinca", "score": 0.5} for _ in range(5)])
