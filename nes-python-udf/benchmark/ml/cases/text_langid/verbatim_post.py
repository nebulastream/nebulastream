# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# ml-case: model=papluca/xlm-roberta-base-language-detection level=verbatim stage=post
# Source: model card (https://huggingface.co/papluca/xlm-roberta-base-language-detection), "How to get started with the
# model", second example: preds = torch.softmax(logits, dim=-1); id2lang = model.config.id2label;
# vals, idxs = torch.max(preds, dim=1); {id2lang[k.item()]: v.item() for k, v in zip(idxs, vals)}.
# Wrapper: the logits arrive as float32 bytes; the result is the dict of the model card as JSON.
import json

import torch

# Wrapper: config.json's id2label as a global
ID2LABEL = {0: "ja", 1: "nl", 2: "ar", 3: "pl", 4: "de", 5: "it", 6: "pt", 7: "tr", 8: "es", 9: "hi", 10: "el", 11: "ur",
            12: "bg", 13: "en", 14: "fr", 15: "zh", 16: "ru", 17: "th", 18: "sw", 19: "vi"}  # Wrapper


class Config:  # Wrapper: model.config without loading config.json (a UDF reads no files)
    def __init__(self, id2label):
        self.id2label = id2label


config = Config(ID2LABEL)  # Wrapper


def post(data):
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1)  # Wrapper

    preds = torch.softmax(logits, dim=-1)

    # Map raw predictions to languages
    id2lang = config.id2label  # Wrapper: was model.config.id2label
    vals, idxs = torch.max(preds, dim=1)
    return json.dumps({id2lang[k.item()]: v.item() for k, v in zip(idxs, vals)})  # Wrapper: json.dumps
