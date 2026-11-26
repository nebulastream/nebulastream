# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# ml-case: model=papluca/xlm-roberta-base-language-detection level=verbatim stage=pre
# Source: model card (https://huggingface.co/papluca/xlm-roberta-base-language-detection), "How to get started with the
# model", second example: tokenizer = AutoTokenizer.from_pretrained(model_ckpt);
# inputs = tokenizer(text, padding=True, truncation=True, return_tensors="pt").
# Wrapper: NES gives the model one float32 tensor of fixed size, so the tokens are padded to 128 (padding="max_length"
# instead of padding=True) and input_ids and attention_mask are concatenated as float32 bytes (the exported model casts
# them back).
import numpy as np
from transformers import AutoTokenizer

model_ckpt = "papluca/xlm-roberta-base-language-detection"
tokenizer = AutoTokenizer.from_pretrained(model_ckpt)

MAX_LENGTH = 128  # Wrapper


def pre(text):
    inputs = tokenizer(text, padding="max_length", max_length=MAX_LENGTH, truncation=True, return_tensors="np")
    # Wrapper: one float32 tensor
    return np.concatenate([inputs["input_ids"][0], inputs["attention_mask"][0]]).astype(np.float32).tobytes()
