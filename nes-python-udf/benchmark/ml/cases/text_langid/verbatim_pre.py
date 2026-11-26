# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# ml-case: model=papluca/xlm-roberta-base-language-detection level=verbatim stage=pre
# Source: model card (https://huggingface.co/papluca/xlm-roberta-base-language-detection), "How to get started with the
# model", second example: tokenizer = AutoTokenizer.from_pretrained(model_ckpt);
# inputs = tokenizer(text, padding=True, truncation=True, return_tensors="pt").
# Wrapper: the model is a stock export (input_ids and attention_mask, int64, dynamic sequence length), one VARSIZED field
# per tensor and one text per call: pre gives the input_ids as int64 bytes (padding=True pads nothing for one text;
# truncation=True cuts at the tokenizer's model_max_length 512), and mask() gives the attention_mask.
import numpy as np
from transformers import AutoTokenizer

model_ckpt = "papluca/xlm-roberta-base-language-detection"
tokenizer = AutoTokenizer.from_pretrained(model_ckpt)


def pre(text):
    inputs = tokenizer(text, padding=True, truncation=True, return_tensors="np")  # Wrapper: was "pt"
    return inputs["input_ids"][0].tobytes()  # Wrapper: the input_ids as int64 bytes


def mask(input_ids):  # Wrapper: the attention_mask of the tokenizer call; without padding, one 1 per id
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()
