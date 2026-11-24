# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# ml-case: model=sentence-transformers/all-MiniLM-L6-v2 level=port stage=post
# The model card's mean_pooling and F.normalize(p=2, dim=1) with numpy instead of torch. The model output is [128, 385]:
# 384 embedding values and the attention mask per token (see verbatim_post.py).
import json

import numpy as np

MAX_LENGTH = 128
HIDDEN = 384


def mean_pooling(token_embeddings, attention_mask):
    input_mask_expanded = attention_mask[:, None]
    return (token_embeddings * input_mask_expanded).sum(axis=0) / max(float(input_mask_expanded.sum()), 1e-9)


def post(data):
    output = np.frombuffer(data, dtype=np.float32).reshape(MAX_LENGTH, HIDDEN + 1)
    sentence_embedding = mean_pooling(output[:, :HIDDEN], output[:, HIDDEN])
    # F.normalize: x / max(||x||_2, eps)
    sentence_embedding = sentence_embedding / max(float(np.linalg.norm(sentence_embedding)), 1e-12)
    # NES: was json.dumps(sentence_embedding.tolist()); in Codon tolist() of a float32 array keeps float32 items, which
    # json.dumps rejects ("Object of type float32 is not JSON serializable").
    return json.dumps([float(x) for x in sentence_embedding])
