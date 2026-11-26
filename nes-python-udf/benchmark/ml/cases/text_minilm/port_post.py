# codon-fuzz: entry=post args=BYTES,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# ml-case: model=sentence-transformers/all-MiniLM-L6-v2 level=port stage=post
# The model card's mean_pooling and F.normalize(p=2, dim=1) with numpy instead of torch. The post takes the model output
# last_hidden_state ([1, L, 384] float32 for the L unpadded tokens) and the attention_mask (the model input field, int64,
# passed through MODEL_INFERENCE).
import json

import numpy as np

HIDDEN = 384


def mean_pooling(token_embeddings, attention_mask):
    input_mask_expanded = attention_mask[:, None].astype(np.float32)
    return (token_embeddings * input_mask_expanded).sum(axis=0) / max(float(input_mask_expanded.sum()), 1e-9)


def post(last_hidden_state, attention_mask):
    attention_mask = np.frombuffer(attention_mask, dtype=np.int64)
    token_embeddings = np.frombuffer(last_hidden_state, dtype=np.float32).reshape(len(attention_mask), HIDDEN)
    sentence_embedding = mean_pooling(token_embeddings, attention_mask)
    # F.normalize: x / max(||x||_2, eps)
    sentence_embedding = sentence_embedding / max(float(np.linalg.norm(sentence_embedding)), 1e-12)
    # NES: was json.dumps(sentence_embedding.tolist()); in Codon tolist() of a float32 array keeps float32 items, which
    # json.dumps rejects ("Object of type float32 is not JSON serializable").
    return json.dumps([float(x) for x in sentence_embedding])
