# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=sentence-transformers/all-MiniLM-L6-v2 level=verbatim stage=pre
# Source: model card (https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2), "Usage (HuggingFace Transformers)":
#   tokenizer = AutoTokenizer.from_pretrained('sentence-transformers/all-MiniLM-L6-v2')
#   encoded_input = tokenizer(sentences, padding=True, truncation=True, return_tensors='pt')
# Wrapper: NES gives each model input tensor as one VARSIZED field of raw bytes. pre gives input_ids of the one sentence of
# a row as int64 bytes (padding=True pads to the longest sentence, so one sentence is not padded; the exported model has a
# dynamic sequence length); mask and token_types give the tokenizer's attention_mask and token_type_ids for these ids.
import numpy as np
from transformers import AutoTokenizer

tokenizer = AutoTokenizer.from_pretrained('sentence-transformers/all-MiniLM-L6-v2')


def pre(text):
    sentences = [text]  # Wrapper
    encoded_input = tokenizer(sentences, padding=True, truncation=True, return_tensors='np')
    return encoded_input['input_ids'][0].astype(np.int64).tobytes()  # Wrapper: int64 bytes


def mask(input_ids):  # Wrapper: the attention_mask of one sentence without padding is one 1 per token
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()


def token_types(input_ids):  # Wrapper: the token_type_ids of one sentence are one 0 per token
    return np.zeros(len(input_ids) // 8, dtype=np.int64).tobytes()
