# codon-fuzz: entry=post args=BYTES,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-4 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=google-bert/bert-base-uncased level=verbatim stage=post
# Source: model card (https://huggingface.co/google-bert/bert-base-uncased), "How to use":
#   unmasker = pipeline('fill-mask', model='bert-base-uncased'); unmasker("Hello I'm a [MASK] model.")
#   -> [{'sequence': "hello i'm a fashion model.", 'score': 0.107, 'token': 4827, 'token_str': 'fashion'}, ...]
# The pipeline's own postprocess() (transformers/pipelines/fill_mask.py, top_k=5): softmax at the mask position, the 5 best
# tokens, token_str = decode([token]), sequence = decode(input_ids with the token at the mask, skip_special_tokens=True).
# Wrapper: the post UDF takes the input_ids (the model input field, int64 bytes, passed through MODEL_INFERENCE) and the
# logits ([1, L, 30522] float32 bytes for the L unpadded tokens): postprocess() gets them as the model_outputs of the
# pipeline's _forward. The result is the list of 5 predictions as JSON.
import json

import torch
from transformers import pipeline

unmasker = pipeline('fill-mask', model='google-bert/bert-base-uncased')


def post(input_ids, data):
    # Wrapper: the outputs of the pipeline's preprocess and _forward, with the logits of MODEL_INFERENCE
    input_ids = torch.frombuffer(bytearray(input_ids), dtype=torch.int64).reshape(1, -1)
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, input_ids.shape[1], -1)
    model_outputs = {"input_ids": input_ids, "logits": logits}
    return json.dumps(unmasker.postprocess(model_outputs))  # Wrapper
