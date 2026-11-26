# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=microsoft/resnet-50 level=verbatim stage=post
# Source: model card (https://huggingface.co/microsoft/resnet-50), "How to use":
#   with torch.no_grad():
#       logits = model(**inputs).logits
#   # model predicts one of the 1000 ImageNet classes
#   predicted_label = logits.argmax(-1).item()
#   print(model.config.id2label[predicted_label])
# and the top 5 of transformers' image-classification pipeline (softmax of the logits, topk).
# Wrapper: the logits [1, 1000] arrive as float32 bytes; the result is JSON. config.json's id2label is the same list as
# google/vit-base-patch16-224's (prepare.py checks it), so the case uses generated/labels_vit_imagenet.py.
import json

import torch
from labels_vit_imagenet import LABELS  # Wrapper

ID2LABEL = dict(enumerate(LABELS.split("\n")))  # Wrapper: config.json's id2label as a global (generated module)


class Config:  # Wrapper: model.config without loading config.json (a UDF reads no files)
    def __init__(self, id2label):
        self.id2label = id2label


class Model:  # Wrapper
    def __init__(self, config):
        self.config = config


model = Model(Config(ID2LABEL))  # Wrapper


def post(data):
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1)  # Wrapper
    # model predicts one of the 1000 ImageNet classes
    predicted_label = logits.argmax(-1).item()
    scores, ids = logits.softmax(-1)[0].topk(5)
    top5 = [{"label": model.config.id2label[i], "score": s} for s, i in zip(scores.tolist(), ids.tolist())]
    return json.dumps({"label": model.config.id2label[predicted_label], "top5": top5})  # Wrapper
