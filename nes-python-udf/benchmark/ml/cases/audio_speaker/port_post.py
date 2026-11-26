# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=microsoft/wavlm-base-plus-sv level=port stage=post
# The model card's torch.nn.functional.normalize, CosineSimilarity and threshold with numpy instead of torch, against
# the stored reference speaker (generated/speaker_wavlm_reference.py, made by prepare.py). As torch does it:
# normalize divides by max(norm, 1e-12); CosineSimilarity divides each vector by max(norm, 1e-8) and sums the product.
import json

import numpy as np

from speaker_wavlm_reference import REFERENCE_EMBEDDINGS

THRESHOLD = 0.86  # the optimal threshold is dataset-dependent


def normalize(x, eps):
    return x / max(float(np.linalg.norm(x)), eps)


REFERENCE = normalize(np.array(REFERENCE_EMBEDDINGS, dtype=np.float32), 1e-12)


def post(data):
    embeddings = normalize(np.frombuffer(data, dtype=np.float32), 1e-12)
    similarity = float(np.sum(normalize(REFERENCE, 1e-8) * normalize(embeddings, 1e-8)))
    return json.dumps({"similarity": similarity, "same_speaker": similarity >= THRESHOLD})
