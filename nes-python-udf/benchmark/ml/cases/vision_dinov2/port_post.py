# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=facebook/dinov2-small level=port stage=post
# The similarity search of verbatim_post.py with numpy instead of torch: L2-normalize the image embedding (pooler_output,
# the CLS token) as torch.nn.functional.normalize (x / max(norm, 1e-12)), cosine similarity against the normalized
# reference embeddings, best match. The reference names and embeddings are constants in generated/dinov2_references.py
# (made by prepare.py).
import base64
import json

import numpy as np

from dinov2_references import EMBEDS, EMBEDS_SHAPE, NAMES

EPS = 1e-12


def normalize(x):
    norm = np.sqrt((x * x).sum(axis=-1, keepdims=True))
    return x / np.maximum(norm, np.float32(EPS))


names = NAMES.split("\n")
references = normalize(np.frombuffer(base64.b64decode(EMBEDS), dtype=np.float32).reshape(EMBEDS_SHAPE))


def post(data):
    embedding = normalize(np.frombuffer(data, dtype=np.float32))
    similarity = references @ embedding
    similarities = {names[i]: float(similarity[i]) for i in range(len(names))}
    return json.dumps({"embedding": [float(v) for v in embedding], "similarity": similarities,
                       "best_match": names[int(similarity.argmax())]})
