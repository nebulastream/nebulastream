# codon-fuzz: entry=post args=VARSIZED,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-4 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=google-bert/bert-base-uncased level=verbatim stage=post
# Source: model card (https://huggingface.co/google-bert/bert-base-uncased), "How to use":
#   unmasker = pipeline('fill-mask', model='bert-base-uncased'); unmasker("Hello I'm a [MASK] model.")
#   -> [{'sequence': "hello i'm a fashion model.", 'score': 0.107, 'token': 4827, 'token_str': 'fashion'}, ...]
# The pipeline's own postprocess() (transformers/pipelines/fill_mask.py, top_k=5): softmax at the mask position, the 5 best
# tokens, token_str = decode([token]), sequence = decode(input_ids with the token at the mask, padding removed,
# skip_special_tokens=True).
# Wrapper: the post UDF takes the original text and the logits ([1, 64, 30522] float32 bytes, 7.8 MB), as a query does
# with post(text, MODEL_INFERENCE(model, pre(text))). postprocess() needs the input ids (mask position, sequence): the
# wrapper tokenizes the text again as pre does and puts the logits of MODEL_INFERENCE in place of the model call. The
# result is the list of 5 predictions as JSON.
import json

import torch
from transformers import pipeline

unmasker = pipeline('fill-mask', model='google-bert/bert-base-uncased')

MAX_LENGTH = 64  # Wrapper


def post(text, data):
    # Wrapper: the outputs of the pipeline's preprocess and _forward, with the logits of MODEL_INFERENCE
    inputs = unmasker.tokenizer(text, return_tensors="pt", padding="max_length", max_length=MAX_LENGTH, truncation=True)
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, MAX_LENGTH, -1)
    model_outputs = {"input_ids": inputs["input_ids"], "logits": logits}
    return json.dumps(unmasker.postprocess(model_outputs))  # Wrapper
