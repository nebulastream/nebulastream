# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=facebook/dinov2-small level=verbatim stage=post
# Source: model card (https://huggingface.co/facebook/dinov2-small), "How to use":
#   outputs = model(**inputs)
#   last_hidden_states = outputs.last_hidden_state
# The model card ends with the features. The exported model gives outputs.pooler_output [1, 384], the CLS token of
# last_hidden_state (Dinov2Model: pooler_output = last_hidden_state[:, 0]), the image embedding.
# Usage (not in the model card, the code a user writes for similarity search with the embedding): L2-normalize
# (torch.nn.functional.normalize), cosine similarity against the embeddings of a few reference images (matmul of the
# normalized embeddings), the best match.
# Wrapper: the reference names and embeddings are constants (generated/dinov2_references.py, made by prepare.py with the
# model's pooler_output of the reference images); the image embedding arrives as float32 bytes; the result is JSON with
# the normalized embedding, the similarities and the best match.
import base64
import json

import torch
import torch.nn.functional as F
from dinov2_references import EMBEDS, EMBEDS_SHAPE, NAMES  # Wrapper

names = NAMES.split("\n")  # Wrapper
references = torch.frombuffer(bytearray(base64.b64decode(EMBEDS)), dtype=torch.float32).reshape(EMBEDS_SHAPE)  # Wrapper
references = F.normalize(references, dim=-1)


def post(data):
    embedding = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1)  # Wrapper: outputs.pooler_output
    embedding = F.normalize(embedding, dim=-1)
    similarity = embedding @ references.T
    best = similarity[0].argmax().item()
    return json.dumps({"embedding": embedding[0].tolist(), "similarity": dict(zip(names, similarity[0].tolist())),  # Wrapper
                       "best_match": names[best]})  # Wrapper
