# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# ml-case: model=papluca/xlm-roberta-base-language-detection level=port stage=post
# The model card's softmax, max and id2label with numpy instead of torch; id2label from config.json. The result is the
# model card's {language: probability} of the most probable language.
import json

import numpy as np

ID2LABEL = {0: "ja", 1: "nl", 2: "ar", 3: "pl", 4: "de", 5: "it", 6: "pt", 7: "tr", 8: "es", 9: "hi", 10: "el", 11: "ur",
            12: "bg", 13: "en", 14: "fr", 15: "zh", 16: "ru", 17: "th", 18: "sw", 19: "vi"}


def softmax(x):
    exp = np.exp(x - x.max())
    return exp / exp.sum()


def post(data):
    preds = softmax(np.frombuffer(data, dtype=np.float32))
    best = int(np.argmax(preds))
    return json.dumps({ID2LABEL[best]: float(preds[best])})
