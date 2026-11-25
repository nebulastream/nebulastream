# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=MIT/ast-finetuned-audioset-10-10-0.4593 level=verbatim stage=post
# Source: transformers' audio-classification pipeline, AudioClassificationPipeline.postprocess with
#   function_to_apply="sigmoid" (AudioSet is multi-label; the config has no problem_type, so the pipeline default would
#   be softmax): probs = logits[0].sigmoid(); scores, ids = probs.topk(top_k);
#   [{"score": score, "label": config.id2label[_id]} ...]
#   https://github.com/huggingface/transformers/blob/v5.24.1/src/transformers/pipelines/audio_classification.py
# Wrapper: the logits arrive as float32 bytes; the result is the pipeline's list as JSON.
import json

import torch
from labels_audioset import VOCAB  # Wrapper

ID2LABEL = dict(enumerate(VOCAB.split("\n")))  # Wrapper: config.json's id2label as a global (generated module)


class Config:  # Wrapper: model.config without loading config.json (a UDF reads no files)
    def __init__(self, id2label):
        self.id2label = id2label


config = Config(ID2LABEL)  # Wrapper
top_k = 5


def post(data):
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1)  # Wrapper
    probs = logits[0].sigmoid()
    scores, ids = probs.topk(top_k)
    scores = scores.tolist()
    ids = ids.tolist()
    labels = [{"score": score, "label": config.id2label[_id]} for score, _id in zip(scores, ids)]
    return json.dumps(labels)  # Wrapper
