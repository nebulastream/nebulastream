# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=cross-encoder/ms-marco-MiniLM-L6-v2 level=verbatim stage=post
# Source: model card (https://huggingface.co/cross-encoder/ms-marco-MiniLM-L6-v2), "Usage with Transformers":
#   with torch.no_grad(): scores = model(**features).logits
# and "Usage with SentenceTransformers": scores = model.predict([(query, passage), ...]) gives [8.607138 -4.320078]. predict
# applies the model's activation_fn to the logits and takes column 0. For this model the activation is Identity (config.json:
# "sbert_ce_default_activation_function": "torch.nn.modules.linear.Identity"), so the score is the raw logit, no sigmoid.
# Wrapper: the logits arrive as float32 bytes ([1, 1]); the result is the score as JSON.
import json

import torch

activation_fn = torch.nn.Identity()  # Wrapper: CrossEncoder's activation_fn from config.json, without loading the model


def post(data):
    scores = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, 1)  # Wrapper: model(**features).logits
    scores = activation_fn(scores)[:, 0]
    return json.dumps(scores[0].item())  # Wrapper
