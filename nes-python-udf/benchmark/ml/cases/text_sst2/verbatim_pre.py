# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=distilbert/distilbert-base-uncased-finetuned-sst-2-english level=verbatim stage=pre
# Source: model card (https://huggingface.co/distilbert/distilbert-base-uncased-finetuned-sst-2-english), "How to Get Started":
#   tokenizer = DistilBertTokenizer.from_pretrained(...); inputs = tokenizer("Hello, my dog is cute", return_tensors="pt")
# Wrapper: NES gives each model input tensor as one VARSIZED field of raw bytes. pre gives input_ids as int64 bytes (not
# padded: the exported model has a dynamic sequence length) and truncates to the model's 512 positions; mask gives the
# tokenizer's attention_mask for these ids.
import numpy as np
from transformers import DistilBertTokenizer

tokenizer = DistilBertTokenizer.from_pretrained("distilbert/distilbert-base-uncased-finetuned-sst-2-english")


def pre(text):
    inputs = tokenizer(text, return_tensors="np", truncation=True)
    return inputs["input_ids"][0].astype(np.int64).tobytes()  # Wrapper: int64 bytes


def mask(input_ids):  # Wrapper: the attention_mask of one sequence without padding is one 1 per token
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()
